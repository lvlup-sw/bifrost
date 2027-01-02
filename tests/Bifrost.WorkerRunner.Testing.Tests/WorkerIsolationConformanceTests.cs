using TUnit.Core;

namespace Bifrost.WorkerRunner.Testing.Tests;

/// <summary>Checks that the conformance kit accepts a correct backend and names the case each defect breaks.</summary>
public class WorkerIsolationConformanceTests
{
    /// <summary>Returns every case name.</summary>
    /// <returns>The case names.</returns>
    public static IEnumerable<string> CaseNames() => WorkerIsolationConformance.Cases.Select(entry => entry.Name);

    /// <summary>Returns each defect with the case that must catch it.</summary>
    /// <returns>The defect and case pairs.</returns>
    public static IEnumerable<(BackendDefect Defect, string Case)> Defects() =>
    [
        (BackendDefect.IgnoresTombstone, "stop-before-start-fences-start"),
        (BackendDefect.IgnoresTombstone, "tombstone-survives-restart"),
        (BackendDefect.StartsTwice, "duplicate-start-accepts-once"),
        (BackendDefect.IgnoresRefusedAcceptance, "refused-acceptance-runs-nothing"),
    ];

    /// <summary>The managed fixture uses one epoch across restart, refusal, acceptance and cleanup.</summary>
    [Test]
    [MethodDataSource(nameof(CaseNames))]
    public Task Case_ManagedBackend_Passes(string name) =>
        WorkerIsolationConformance.Find(name).RunAsync(new ReferenceTarget(BackendDefect.None, epoch: new("fixture", 7)));

    /// <summary>Declaring an epoch requires an enforcing backend and observations for that epoch.</summary>
    [Test]
    [Arguments(BackendDefect.MissingEpochGuard)]
    [Arguments(BackendDefect.StaleEpoch)]
    public async Task Case_MissingManagedEnforcement_IsRejected(BackendDefect defect)
    {
        var target = new ReferenceTarget(defect, epoch: new("fixture", 7));
        await Assert.ThrowsAsync<WorkerIsolationConformanceException>(
            () => WorkerIsolationConformance.Find("duplicate-start-accepts-once").RunAsync(target));
    }

    /// <summary>A correct backend passes every case.</summary>
    /// <param name="name">The case name.</param>
    /// <returns>A task.</returns>
    [Test]
    [MethodDataSource(nameof(CaseNames))]
    public async Task Case_CorrectBackend_Passes(string name)
    {
        await WorkerIsolationConformance.Find(name).RunAsync(new ReferenceTarget(BackendDefect.None));
    }

    /// <summary>A backend with one defect fails the case that states the broken rule.</summary>
    /// <param name="defect">The defect.</param>
    /// <param name="name">The case that must fail.</param>
    /// <returns>A task.</returns>
    [Test]
    [MethodDataSource(nameof(Defects))]
    public async Task Case_DefectiveBackend_Fails(BackendDefect defect, string name)
    {
        var target = new ReferenceTarget(defect);
        var failure = await Assert.ThrowsAsync<WorkerIsolationConformanceException>(
            () => WorkerIsolationConformance.Find(name).RunAsync(target));
        await Assert.That(failure!.Message).StartsWith(name + ":");
    }

    /// <summary>A backend that cancels a clean-up stop fails a passing case and does not replace a case failure.</summary>
    /// <param name="defect">The defect.</param>
    /// <param name="breach">The text that the failure must carry.</param>
    /// <returns>A task.</returns>
    [Test]
    [Arguments(BackendDefect.None, "the clean-up did not stop")]
    [Arguments(BackendDefect.IgnoresRefusedAcceptance, "a refused start reported")]
    public async Task Case_BackendCancelsCleanUpStop_ReportsConformanceFailure(BackendDefect defect, string breach)
    {
        var target = new ReferenceTarget(defect, cancelsStop: true);

        var failure = await Assert.ThrowsAsync<WorkerIsolationConformanceException>(
            () => WorkerIsolationConformance.Find("refused-acceptance-runs-nothing").RunAsync(target));

        await Assert.That(failure!.Message).Contains(breach);
    }

    /// <summary>A cancellation by the caller still stops the run when the clean-up stop is also cancelled.</summary>
    /// <returns>A task.</returns>
    [Test]
    public async Task Case_CallerCancels_ThrowsCancellation()
    {
        var target = new ReferenceTarget(BackendDefect.None, cancelsStop: true);

        await Assert.That(() => WorkerIsolationConformance.Find("refused-acceptance-runs-nothing")
                .RunAsync(target, new CancellationToken(canceled: true)))
            .Throws<OperationCanceledException>();
    }

    /// <summary>The kit names its cases uniquely and covers the contract that the design lists.</summary>
    /// <returns>A task.</returns>
    [Test]
    public async Task Cases_AllNamed_AreUniqueAndComplete()
    {
        var names = WorkerIsolationConformance.Cases.Select(entry => entry.Name).ToList();
        await Assert.That(names.Distinct().Count()).IsEqualTo(names.Count);
        await Assert.That(names.Count).IsEqualTo(13);
    }
}
