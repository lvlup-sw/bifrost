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

    /// <summary>The kit names its cases uniquely and covers the contract that the design lists.</summary>
    /// <returns>A task.</returns>
    [Test]
    public async Task Cases_AllNamed_AreUniqueAndComplete()
    {
        var names = WorkerIsolationConformance.Cases.Select(entry => entry.Name).ToList();
        await Assert.That(names.Distinct().Count()).IsEqualTo(names.Count);
        await Assert.That(names.Count).IsEqualTo(11);
    }
}
