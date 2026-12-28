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
    [Arguments(false)]
    [Arguments(true)]
    public async Task CancelledWaiterDoesNotCancelOrRestartTheOwner(bool cancelFirst)
    {
        var result = new TaskCompletionSource<IConnectionMultiplexer>(TaskCreationOptions.RunContinuationsAsynchronously);
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        await using var owner = new SharedRedisConnection(() => result.Task.WaitAsync(TimeSpan.FromSeconds(30)), owned: false);
        using var cancellation = new CancellationTokenSource();

        var first = owner.GetAsync(cancelFirst ? cancellation.Token : CancellationToken.None);
        var second = owner.GetAsync(cancelFirst ? CancellationToken.None : cancellation.Token);
        await cancellation.CancelAsync();
        result.SetResult(multiplexer);

        var canceled = cancelFirst ? first : second;
        var survivor = cancelFirst ? second : first;
        await ((Task)canceled).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        await Assert.That(canceled.IsCanceled).IsTrue();
        await Assert.That(await survivor).IsSameReferenceAs(multiplexer);
        await Assert.That(await owner.GetAsync()).IsSameReferenceAs(multiplexer);
        await Assert.That(owner.FactoryCalls).IsEqualTo(1);
    }

    [Test]
    public async Task FactoryCanTriggerShutdownBeforeReturningItsTask()
    {
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        SharedRedisConnection? connection = null;
        connection = new SharedRedisConnection(() =>
        {
            ArgumentNullException.ThrowIfNull(connection);
            connection.Dispose();
            return Task.FromResult(multiplexer);
        }, owned: true);

        await connection.GetAsync();
        await connection.DisposeAsync();

        multiplexer.Received(1).Dispose();
        await multiplexer.DidNotReceive().DisposeAsync();
    }

    [Test]
    public async Task SynchronousFactoryFailureIsPublishedAndCanBeRetried()
    {
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        var calls = 0;
        await using var connection = new SharedRedisConnection(
            () => ++calls == 1 ? throw new IOException("opening") : Task.FromResult(multiplexer),
            owned: false);

        await Assert.That(() => connection.GetAsync()).Throws<IOException>();
        await Assert.That(await connection.GetAsync()).IsSameReferenceAs(multiplexer);
        await Assert.That(connection.FactoryCalls).IsEqualTo(2);
    }

    [Test]
    public async Task OnlyOneDisposerOwnsTheLateResult()
    {
        var result = new TaskCompletionSource<IConnectionMultiplexer>(TaskCreationOptions.RunContinuationsAsynchronously);
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        var owner = new SharedRedisConnection(() => result.Task.WaitAsync(TimeSpan.FromSeconds(30)), owned: true);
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
