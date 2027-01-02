// =============================================================================
// <copyright file="OptimalDefaultsRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>Unit tests for BFI034 (U-23): optimal-by-default options, bounded cache capacities, and GroupCommitLane batching.</summary>
public sealed class OptimalDefaultsRuleTests
{
    private static string DefaultScope => AnalyzerHarness.Scope(
        BfiCatalog.Bfi034,
        """
        "entryPoint": "unconditional optimal defaults"
        """);

    [Test]
    public async Task RejectsFastPathDisableAndBoundedCacheOptOutBooleansWhileAllowingNormalFeatureFlags()
    {
        const string source = """
            namespace Fixture.Product;

            public sealed class LedgerOptions
            {
                public bool UseBitFasterCache { get; set; } = true;

                public bool UseBoundedCache { get; set; } = true;

                public bool UseHybridCache { get; set; } = true;

                public bool UseFusionCache { get; set; } = true;

                public bool EnableQueryCache { get; set; } = true;

                public bool EnableFusedStepSession { get; set; } = true;

                public bool DisableFastBatchPath { get; set; }

                public bool? EnableLegacyFallback { get; set; }

                public bool RequireAuthenticatedCalls { get; set; } = true;

                public bool DisableTagging { get; set; }

                public bool? BatchDispatch { get; set; }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, DefaultScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([
            BfiCatalog.Bfi034,
            BfiCatalog.Bfi034,
            BfiCatalog.Bfi034,
            BfiCatalog.Bfi034,
            BfiCatalog.Bfi034,
            BfiCatalog.Bfi034,
            BfiCatalog.Bfi034,
            BfiCatalog.Bfi034,
        ]);
    }

    [Test]
    public async Task RejectsNullableOrNonPositiveCacheCapacityPropertiesAndAllowsPositiveBoundedLimits()
    {
        const string source = """
            namespace Fixture.Product;

            public sealed class FusionOptions
            {
                public long? MemoryCacheSizeLimit { get; set; }

                public int ZeroCacheCapacity { get; set; } = 0;

                public int NegativeMaxCacheEntries { get; set; } = -1;

                public long ValidMemoryCacheSizeLimit { get; set; } = 10_000L;

                public int ValidCacheCapacity { get; set; } = 4_096;
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, DefaultScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([
            BfiCatalog.Bfi034,
            BfiCatalog.Bfi034,
            BfiCatalog.Bfi034,
        ]);
    }

    [Test]
    public async Task RejectsDegenerateGroupCommitLaneDefaultsAndSingleItemOrZeroLingerCallSites()
    {
        const string brokenDefaults = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;

            namespace Bifrost.Durable.Workflow.Kernel;

            internal sealed class GroupCommitLane<TIn, TOut>
            {
                internal GroupCommitLane(
                    Func<ReadOnlyMemory<TIn>, Memory<TOut>, CancellationToken, ValueTask> executeBatchAsync,
                    int maxBatchSize = 8,
                    int maxConcurrency = 1,
                    TimeSpan? maxLinger = null)
                {
                    _ = executeBatchAsync;
                    _ = maxBatchSize;
                    _ = maxConcurrency;
                    _ = maxLinger;
                }
            }
            """;

        var defaultResult = await AnalyzerHarness.RunAsync(brokenDefaults, DefaultScope);

        await Assert.That(defaultResult.CompilerErrors).IsEmpty();
        await Assert.That(defaultResult.Ids).IsEquivalentTo([BfiCatalog.Bfi034, BfiCatalog.Bfi034]);

        const string callSites = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Bifrost.Durable.Workflow.Kernel;

            namespace Bifrost.Durable.Workflow.Kernel
            {
                internal sealed class GroupCommitLane<TIn, TOut>
                {
                    internal GroupCommitLane(
                        Func<ReadOnlyMemory<TIn>, Memory<TOut>, CancellationToken, ValueTask> executeBatchAsync,
                        int maxBatchSize = 64,
                        int maxConcurrency = 2,
                        TimeSpan? minLinger = null,
                        TimeSpan? maxLinger = null)
                    {
                        _ = executeBatchAsync;
                        _ = maxBatchSize;
                        _ = maxConcurrency;
                        _ = minLinger;
                        _ = maxLinger;
                    }
                }
            }

            namespace Fixture.Product
            {
                internal static class LaneFactory
                {
                    internal static GroupCommitLane<int, int> BrokenSingleItem() =>
                        new(ExecuteAsync, maxBatchSize: 1, maxLinger: TimeSpan.FromMicroseconds(500));

                    internal static GroupCommitLane<int, int> BrokenZeroLingerField() =>
                        new(ExecuteAsync, maxBatchSize: 64, maxLinger: TimeSpan.Zero);

                    internal static GroupCommitLane<int, int> BrokenZeroLingerCall() =>
                        new(ExecuteAsync, maxBatchSize: 64, maxLinger: TimeSpan.FromMicroseconds(0));

                    internal static GroupCommitLane<int, int> CleanDefault() =>
                        new(ExecuteAsync);

                    internal static GroupCommitLane<int, int> CleanExplicit() =>
                        new(ExecuteAsync, maxBatchSize: 64, maxConcurrency: 2, minLinger: TimeSpan.Zero, maxLinger: TimeSpan.FromMicroseconds(500));

                    private static ValueTask ExecuteAsync(ReadOnlyMemory<int> inputs, Memory<int> outputs, CancellationToken cancellationToken)
                    {
                        _ = inputs;
                        _ = outputs;
                        _ = cancellationToken;
                        return ValueTask.CompletedTask;
                    }
                }
            }
            """;

        var callSiteResult = await AnalyzerHarness.RunAsync(callSites, DefaultScope);

        await Assert.That(callSiteResult.CompilerErrors).IsEmpty();
        await Assert.That(callSiteResult.Ids).IsEquivalentTo([
            BfiCatalog.Bfi034,
            BfiCatalog.Bfi034,
            BfiCatalog.Bfi034,
        ]);
    }

    [Test]
    public async Task RejectsBoundedCacheLfuForegroundDefaultOrCallSiteAndEnforcesFusionDisableTaggingDefault()
    {
        const string brokenLfuAndTagging = """
            namespace Bifrost.Caching
            {
                internal enum CacheMaintenance
                {
                    Foreground,
                    ThreadPool,
                }

                internal static class BoundedCache
                {
                    public static object Lfu<TKey, TValue>(
                        int capacity,
                        CacheMaintenance maintenance = CacheMaintenance.Foreground) =>
                        (capacity, maintenance);
                }
            }

            namespace Bifrost.Caching.Fusion
            {
                public sealed class BifrostFusionCacheOptions
                {
                    public bool DisableTagging { get; set; } = false;
                }
            }

            namespace Fixture.Product
            {
                using Bifrost.Caching;

                internal static class Consumer
                {
                    internal static object ExplicitForeground() =>
                        BoundedCache.Lfu<int, int>(32, CacheMaintenance.Foreground);

                    internal static object ExplicitThreadPool() =>
                        BoundedCache.Lfu<int, int>(32, CacheMaintenance.ThreadPool);
                }
            }
            """;

        var broken = await AnalyzerHarness.RunAsync(brokenLfuAndTagging, DefaultScope);

        await Assert.That(broken.CompilerErrors).IsEmpty();
        await Assert.That(broken.Ids).IsEquivalentTo([
            BfiCatalog.Bfi034,
            BfiCatalog.Bfi034,
            BfiCatalog.Bfi034,
        ]);

        const string uninitializedTaggingAndOptimalLfu = """
            namespace Bifrost.Caching
            {
                internal enum CacheMaintenance
                {
                    Foreground,
                    ThreadPool,
                }

                internal static class BoundedCache
                {
                    public static object Lfu<TKey, TValue>(
                        int capacity,
                        CacheMaintenance maintenance = CacheMaintenance.ThreadPool) =>
                        (capacity, maintenance);
                }
            }

            namespace Bifrost.Caching.Fusion
            {
                public sealed class BifrostFusionCacheOptions
                {
                    public bool DisableTagging { get; set; }
                }
            }
            """;

        var uninitialized = await AnalyzerHarness.RunAsync(uninitializedTaggingAndOptimalLfu, DefaultScope);

        await Assert.That(uninitialized.CompilerErrors).IsEmpty();
        await Assert.That(uninitialized.Ids).IsEquivalentTo([BfiCatalog.Bfi034]);

        const string cleanOptimalDefaults = """
            namespace Bifrost.Caching
            {
                internal enum CacheMaintenance
                {
                    Foreground,
                    ThreadPool,
                }

                internal static class BoundedCache
                {
                    public static object Lfu<TKey, TValue>(
                        int capacity,
                        CacheMaintenance maintenance = CacheMaintenance.ThreadPool) =>
                        (capacity, maintenance);
                }
            }

            namespace Bifrost.Caching.Fusion
            {
                public sealed class BifrostFusionCacheOptions
                {
                    public bool DisableTagging { get; set; } = true;
                }
            }

            namespace Fixture.Product
            {
                using Bifrost.Caching;

                internal static class Consumer
                {
                    internal static object DefaultLfu() => BoundedCache.Lfu<int, int>(32);
                }
            }
            """;

        var clean = await AnalyzerHarness.RunAsync(cleanOptimalDefaults, DefaultScope);

        await Assert.That(clean.CompilerErrors).IsEmpty();
        await Assert.That(clean.Ids).IsEmpty();
    }
}
