using Bifrost.Client;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task ConcurrentRetriesAcrossPoolsShareOneGenerationWithoutLockUpgrade()
    {
        await using var fixture = await Fixture.StartAsync();
        var scope = Guid.NewGuid().ToString("N");
        var first = Dedicated() with { ProvenEffectFree = _ => true };
        var second = first with { Pool = Guid.NewGuid().ToString("N"), Environment = Guid.NewGuid(), Label = "Peer" };
        await FailuresAsync(fixture, first, 100, scope);
        await FailuresAsync(fixture, second, 100, scope);
        await using var host = await QueueHostAsync(fixture, first);
        await using var peer = await QueueHostAsync(fixture, second);
        using var left = QueueHttp(host);
        using var right = QueueHttp(peer);
        var a = new BifrostClient(left);
        var b = new BifrostClient(right);
        var x = CommandFor(first, "Retry");
        var y = CommandFor(second, "Retry");
        var one = x with { Confirmation = (await a.ManageQueueAsync(x)).Confirmation };
        var two = y with { Confirmation = (await b.ManageQueueAsync(y)).Confirmation };
        var results = await Task.WhenAll(a.ManageQueueAsync(one), b.ManageQueueAsync(two)).WaitAsync(TimeSpan.FromMinutes(1));
        foreach (var receipt in results) await Assert.That(receipt.Succeeded).IsEqualTo(100);
        foreach (var queue in new[] { first, second })
            await Assert.That(await CountJobsAsync(fixture, queue, "operation_key LIKE 'operator-%'")).IsEqualTo(100L);
    }
}
