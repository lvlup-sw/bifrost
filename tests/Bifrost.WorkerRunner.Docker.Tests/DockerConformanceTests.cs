using Bifrost.WorkerRunner.Testing;

using TUnit.Core;

namespace Bifrost.WorkerRunner.Docker.Tests;

/// <summary>Runs the isolation conformance kit against a real Docker Engine.</summary>
public class DockerConformanceTests
{
    /// <summary>Returns every case name.</summary>
    /// <returns>The case names.</returns>
    public static IEnumerable<string> CaseNames() => WorkerIsolationConformance.Cases.Select(entry => entry.Name);

    /// <summary>The Docker backend passes the conformance case.</summary>
    /// <param name="name">The case name.</param>
    /// <returns>A task.</returns>
    [Test]
    [SkipIfNoDocker]
    [MethodDataSource(nameof(CaseNames))]
    public async Task Case_DockerBackend_Passes(string name)
    {
        await WorkerIsolationConformance.Find(name).RunAsync(new DockerConformanceTarget());
    }
}
