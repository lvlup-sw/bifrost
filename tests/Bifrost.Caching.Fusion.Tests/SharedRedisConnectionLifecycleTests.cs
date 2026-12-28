// =============================================================================
// <copyright file="SharedRedisConnectionLifecycleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using StackExchange.Redis;

namespace Bifrost.Caching.Fusion.Tests;

[Property("Category", "Unit")]
public sealed class SharedRedisConnectionLifecycleTests
{
    [Test]
    public async Task CancelledFollowerDoesNotCancelOrRestartTheOwner()
    {
        var result = new TaskCompletionSource<IConnectionMultiplexer>(TaskCreationOptions.RunContinuationsAsynchronously);
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        await using var owner = new SharedRedisConnection(() => result.Task, owned: false);
        using var cancellation = new CancellationTokenSource();

        var leader = owner.GetAsync();
        var follower = owner.GetAsync(cancellation.Token);
        await cancellation.CancelAsync();
        result.SetResult(multiplexer);

        await Assert.That(async () => { await follower; }).Throws<OperationCanceledException>();
        await Assert.That(await leader).IsSameReferenceAs(multiplexer);
        await Assert.That(await owner.GetAsync()).IsSameReferenceAs(multiplexer);
        await Assert.That(owner.FactoryCalls).IsEqualTo(1);
    }

    [Test]
    public async Task OnlyOneDisposerOwnsTheLateResult()
    {
        var result = new TaskCompletionSource<IConnectionMultiplexer>(TaskCreationOptions.RunContinuationsAsynchronously);
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        var owner = new SharedRedisConnection(() => result.Task, owned: true);
        var leader = owner.GetAsync();
        var follower = owner.GetAsync();

        owner.Dispose();
        await owner.DisposeAsync();
        result.SetResult(multiplexer);
        await Task.WhenAll(leader, follower);

        multiplexer.Received(1).Dispose();
        await multiplexer.DidNotReceive().DisposeAsync();
    }
}
