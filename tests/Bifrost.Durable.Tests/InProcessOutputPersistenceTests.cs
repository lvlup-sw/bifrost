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
        using var lifetime = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));

        await Assert.That(() => InProcessWorkerLauncher.PersistAsync(
                () => Task.FromException(new InvalidOperationException("storage unavailable")), lifetime.Token))
            .Throws<OperationCanceledException>();
    }
}
