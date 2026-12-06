using TUnit.Core;

namespace Strategos.Infrastructure.Tests;

public sealed class DependencyTests
{
    // Verify CommunityToolkit.HighPerformance is available
    //
    // Verify BitFaster.Caching is available
    //
    // Verify MemoryPack is available
    [Test]
    public async Task InfrastructureProject_HighPerformancePackages_CanResolve()
    {
        var spanOwnerType = typeof(CommunityToolkit.HighPerformance.Buffers.SpanOwner<int>);
        await Assert.That(spanOwnerType).IsNotNull();

        var concurrentLruType = typeof(BitFaster.Caching.Lru.ConcurrentLru<string, string>);
        await Assert.That(concurrentLruType).IsNotNull();

        var memoryPackType = typeof(MemoryPack.MemoryPackSerializer);
        await Assert.That(memoryPackType).IsNotNull();
    }
}
