using Bifrost.Durable.Workflow.Supervisor;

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
            lifetime.Token);

        await Assert.That(attempts).IsEqualTo(3);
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
            }, lifetime.Token)).Throws<OperationCanceledException>();

        await Assert.That(attempts).IsEqualTo(1);
    }

    [Test]
    public async Task AnExpiredLaunchDoesNotAttemptAnotherWrite()
    {
        await Assert.That(() => InProcessWorkerLauncher.PersistAsync(
            static () => throw new InvalidOperationException("unexpected storage call"),
            new CancellationToken(canceled: true))).Throws<OperationCanceledException>();
    }
}
