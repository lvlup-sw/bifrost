using System.Security.Cryptography;
using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Server;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    [Test]
    [Property("Consumer", "310")]
    public async Task JobTagsAreScoped()
    {
        await using var source = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
        var connection = connectionScope.Connection;
        var store = new OperationsStore(source, "public", RandomNumberGenerator.GetBytes(32));
        await store.InstallJobsAsync();
        var first = NewRequest();
        var second = first with { InvocationId = Guid.NewGuid(), OperationKey = "two" };
        var foreign = first with { Tenant = Guid.NewGuid().ToString("N"), InvocationId = Guid.NewGuid() };
        foreach (var request in new[] { first, second, foreign })
        {
            await using var tx = await connection.BeginTransactionAsync();
            await this.RecordAsync(tx, request);
            await this.allocator.AdmitAsync(tx, request, new() { Pool = 5, PerTenant = 5 });
            await Assert.ThrowsAsync<ArgumentException>(() =>
                store.DescribeJobAsync(tx, request.Tenant, request.InvocationId, "import", ["sys:pool=spoof"]));
            await store.DescribeJobAsync(tx, request.Tenant, request.InvocationId, "import", ["app:west"]);
            await FencedCommit.CommitOnceAsync(tx);
        }

        await using var host = await WorkflowCoordinatorTests.OperationsHostAsync(store, first.Tenant);
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var client = new BifrostClient(http);
        var query = new RunSearchV1 { Limit = 1, Tags = ["sys:pool=" + first.Pool, "app:west", "sys:definition=import"] };
        var page = await client.SearchJobsAsync(query);
        await Assert.That(page.Cursor).IsNotNull();
        var next = await client.SearchJobsAsync(query with { Cursor = page.Cursor });
        await Assert.That(next.Cursor).IsNull();
        await Assert.That(new[] { page.Runs.Single().RunId, next.Runs.Single().RunId })
            .IsEquivalentTo(new[] { first.InvocationId.ToString(), second.InvocationId.ToString() });
        await Assert.ThrowsAsync<HttpRequestException>(() => client.SearchRunsAsync(query with { Cursor = page.Cursor }));
        await Assert.That((await client.SearchJobsAsync(query with { Tags = ["app:east"] })).Runs.Count).IsEqualTo(0);
    }

    [Test]
    [Property("Consumer", "254")]
    public async Task QueueSamplesAreShared()
    {
        await using var source = await this.StartAsync();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
        var connection = connectionScope.Connection;
        var store = new OperationsStore(source, "public", RandomNumberGenerator.GetBytes(32));
        var first = NewRequest();
        var query = new OperationsQueryV1 { View = "CapacitySample", Pool = first.Pool };
        await using var host = await WorkflowCoordinatorTests.OperationsHostAsync(store, first.Tenant);
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var client = new BifrostClient(http);
        await this.AdmitAsync(connection, first);
        var reads = await Task.WhenAll(Enumerable.Range(0, 64).Select(_ => client.ObserveAsync(query)));
        await Assert.That(reads.Select(x => x.ObservedAt).Distinct().Count()).IsEqualTo(1);
        await Assert.That(reads[0].Pending).IsEqualTo(1);
        await using var peer = await WorkflowCoordinatorTests.OperationsHostAsync(store, "foreign");
        using var other = new HttpClient { BaseAddress = new Uri(peer.Urls.Single()) };
        await Assert.That((await new BifrostClient(other).ObserveAsync(query)).Status).IsEqualTo("Unknown");
        await Assert.That((await client.ObserveAsync(query with { Key = "other" })).Status).IsEqualTo("Unknown");
        await Task.Delay(1050);
        await Assert.That((await client.ObserveAsync(query)).ObservedAt).IsNotEqualTo(reads[0].ObservedAt);
    }
}
