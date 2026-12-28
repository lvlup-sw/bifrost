using Bifrost.Durable.Workflow.Supervisor;
using Microsoft.Extensions.Time.Testing;

namespace Bifrost.Durable.Tests;

/// <summary>A completed in-process output survives a transient storage failure instead of being discarded.</summary>
public sealed class InProcessOutputPersistenceTests
{
    [Test]
    public async Task ATransientStorageFailureIsRetriedUntilTheOutputIsStored()
    {
        var attempts = 0;
        using var lifetime = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));

        await InProcessWorkerLauncher.PersistAsync(() =>
            ++attempts < 3 ? Task.FromException(new InvalidOperationException("storage unavailable")) : Task.CompletedTask,
            TimeProvider.System, lifetime.Token);

        await Assert.That(attempts).IsEqualTo(3);
    }

    [Test]
    public async Task EachRetryWaitsForTheDoubledBackoffOfTheLauncherClock()
    {
        var clock = new FakeTimeProvider();
        var attempts = 0;
        var pending = InProcessWorkerLauncher.PersistAsync(() =>
            ++attempts < 4 ? Task.FromException(new InvalidOperationException("storage unavailable")) : Task.CompletedTask,
            clock, CancellationToken.None);

        for (int retry = 0; retry < 3; retry++)
        {
            clock.Advance(TimeSpan.FromMilliseconds((50 << retry) - 1));
            await Assert.That(attempts).IsEqualTo(retry + 1);
            clock.Advance(TimeSpan.FromMilliseconds(1));
            await Assert.That(attempts).IsEqualTo(retry + 2);
        }

        await pending.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Test]
    public async Task RetriesStopWhenTheLaunchLifetimeEnds()
    {
        using var lifetime = new CancellationTokenSource();
        int attempts = 0;
        await Assert.That(() => InProcessWorkerLauncher.PersistAsync(
            () =>
            {
                attempts++;
                lifetime.Cancel();
                return Task.FromException(new InvalidOperationException("storage unavailable"));
            }, TimeProvider.System, lifetime.Token)).Throws<OperationCanceledException>();

        await Assert.That(attempts).IsEqualTo(1);
    }

    [Test]
    public async Task AnExpiredLaunchDoesNotAttemptAnotherWrite()
    {
        await Assert.That(() => InProcessWorkerLauncher.PersistAsync(
            static () => throw new InvalidOperationException("unexpected storage call"),
            TimeProvider.System, new CancellationToken(canceled: true))).Throws<OperationCanceledException>();
    }
}
