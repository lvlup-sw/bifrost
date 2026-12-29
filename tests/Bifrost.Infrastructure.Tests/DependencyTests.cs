using Bifrost.Infrastructure.ArtifactStores;

using TUnit.Core;

namespace Bifrost.Infrastructure.Tests;

/// <summary>
/// The compiled infrastructure assembly references the bounded cache and binary serializer packages that it
/// uses, and no pooled-buffer package beside the shared buffer owners (U-21).
/// </summary>
public sealed class DependencyTests
{
    [Test]
    public async Task InfrastructureProject_HighPerformancePackages_CanResolve()
    {
        var references = typeof(InMemoryArtifactStore).Assembly.GetReferencedAssemblies()
            .Select(reference => reference.Name)
            .ToList();

        await Assert.That(references).Contains("BitFaster.Caching");
        await Assert.That(references).Contains("MemoryPack.Core");
        await Assert.That(references).DoesNotContain("CommunityToolkit.HighPerformance");
    }
}
