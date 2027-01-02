// =============================================================================
// <copyright file="DefaultConfigurationParityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Text.RegularExpressions;
using Bifrost.Caching.Fusion;
using Bifrost.Client;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Infrastructure.ExecutionLedgers;
using Bifrost.Infrastructure.Selection;
using Bifrost.Ontology.Npgsql;
using Bifrost.Server;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// U-23 (`BFI034`, Check 23.5): verifies that zero-config default options and DI registrations
/// across <c>src/</c> run the bounded, batched, HTTP/2-multiplexed runtime profile out of the box,
/// and that <c>benchmarks/</c> carries no forbidden opt-out toggle overrides or sub-1024 HTTP/2 caps.
/// </summary>
public sealed class DefaultConfigurationParityTests
{
    private static readonly Regex ForbiddenOptOutAssignmentPattern = new(
        @"\b(?:UseBitFasterCache|UseBoundedCache|EnableFusedStepSession|EnableEagerAdmission|EnableEagerOutcomeResume|FuseContinuationInOutcomeTransaction|AllowObserverOnFusedContinuation)\s*=",
        RegexOptions.CultureInvariant);

    private static readonly Regex Sub1024KestrelHttp2StreamsPattern = new(
        @"MaxStreamsPerConnection\s*=\s*(?:[1-9][0-9]{0,2}|10[01][0-9]|102[0-3])\b",
        RegexOptions.CultureInvariant);

    /// <summary>Default-constructed options across caching, durable dispatch, ontology, and transport satisfy optimal invariants.</summary>
    [Test]
    public async Task DefaultConstructedOptions_SatisfyOptimalRuntimeInvariants()
    {
        var fusion = new BifrostFusionCacheOptions();
        await Assert.That(fusion.MemoryCacheSizeLimit >= 1_000L).IsTrue()
            .Because("BifrostFusionCacheOptions.MemoryCacheSizeLimit must bound L1 MemoryCache out of the box.");
        await Assert.That(fusion.CacheKeyPrefix).IsNull()
            .Because("BifrostFusionCacheOptions.CacheKeyPrefix must default to null to avoid double prefixing with RedisInstanceName.");
        await Assert.That(fusion.MemoryCacheCompactionPercentage).IsEqualTo(BifrostFusionCacheOptions.DefaultMemoryCacheCompactionPercentage)
            .Because("BifrostFusionCacheOptions.MemoryCacheCompactionPercentage must default to 0.10 to limit L1 compaction spikes.");
        await Assert.That(fusion.DistributedCacheCircuitBreakerDuration > TimeSpan.Zero).IsTrue()
            .Because("BifrostFusionCacheOptions.DistributedCacheCircuitBreakerDuration must fail fast during Redis outages.");
        await Assert.That(fusion.BackplaneCircuitBreakerDuration > TimeSpan.Zero).IsTrue()
            .Because("BifrostFusionCacheOptions.BackplaneCircuitBreakerDuration must fail fast during backplane outages.");
        await Assert.That(fusion.AutoRecoveryMaxItems >= 1_000).IsTrue()
            .Because("BifrostFusionCacheOptions.AutoRecoveryMaxItems must bound the auto-recovery queue out of the box.");
        await Assert.That(fusion.DisableTagging).IsTrue()
            .Because("BifrostFusionCacheOptions.DisableTagging must default to true so GetOrCreateAsync skips tag-wildcard L1/L2 probes.");

        var boundedCacheText = File.ReadAllText(RepoTree.RequireFile("src/Shared/Caching/BoundedCache.cs"));
        await Assert.That(boundedCacheText.Contains("CacheMaintenance maintenance = CacheMaintenance.ThreadPool", StringComparison.Ordinal)).IsTrue()
            .Because("BoundedCache.Lfu must default maintenance to CacheMaintenance.ThreadPool.");

        var ledger = new StepExecutionLedgerOptions();
        await Assert.That(ledger.CacheCapacity >= 1_000).IsTrue()
            .Because("StepExecutionLedgerOptions.CacheCapacity must bound W-TinyLFU cache entries out of the box.");

        var belief = new InMemoryBeliefStoreOptions();
        await Assert.That(belief.MaxCapacity >= 1_000).IsTrue()
            .Because("InMemoryBeliefStoreOptions.MaxCapacity must bound ConcurrentLru belief entries out of the box.");

        var dispatcher = new PostgresWorkDispatcherOptions();
        await Assert.That(dispatcher.WorkerCount >= 64).IsTrue()
            .Because("PostgresWorkDispatcherOptions.WorkerCount must default to concurrent batch execution.");
        await Assert.That(dispatcher.PrefetchPerWorker).IsEqualTo(0)
            .Because("PostgresWorkDispatcherOptions.PrefetchPerWorker must default to 0 to prevent head-of-line lease hoarding.");
        await Assert.That(dispatcher.LeaseDuration).IsEqualTo(TimeSpan.FromSeconds(30))
            .Because("PostgresWorkDispatcherOptions.LeaseDuration must default to 30 seconds.");
        await Assert.That(dispatcher.MaxGrantBatchSize >= 64).IsTrue()
            .Because("PostgresWorkDispatcherOptions.MaxGrantBatchSize must default to amortized UNNEST batching.");
        await Assert.That(dispatcher.CompletionBatchSize >= 64).IsTrue()
            .Because("PostgresWorkDispatcherOptions.CompletionBatchSize must default to amortized completion batching.");

        var durable = new DurableWorkflowOptions();
        await Assert.That(durable.EnableRemotePoolNotify).IsTrue()
            .Because("DurableWorkflowOptions.EnableRemotePoolNotify must be enabled by default.");

        var route = new DurableJobRoute(
            "sha256:0000000000000000000000000000000000000000000000000000000000000000",
            new VersionedKey("job", 1),
            "pool",
            new AllocationLimits { Pool = 64, PerTenant = 64 });
        await Assert.That(route.Pending.Pool >= 65_536 && route.Pending.PerTenant >= 65_536).IsTrue()
            .Because("DurableJobRoute.Pending must not throttle out-of-the-box admission below benchmark pending watermarks.");

        var pgVector = new PgVectorOptions();
        await Assert.That(pgVector.IndexType).IsEqualTo(PgVectorIndexType.Hnsw)
            .Because("PgVectorOptions.IndexType must default to HNSW.");
        await Assert.That(pgVector.IterativeScan?.Mode).IsEqualTo(IterativeScanMode.StrictOrder)
            .Because("PgVectorOptions.IterativeScan must default to StrictOrder so filtered HNSW queries never under-return rows.");
    }

    /// <summary>Server, Handler SDK, and Client transport registrations configure HTTP/2 multiplexing out of the box.</summary>
    [Test]
    public async Task TransportRegistrationsAndClientFactory_EnableHttp2MultiplexingByDefault()
    {
        var serverServices = new ServiceCollection();
        serverServices.AddBifrostServer("Host=localhost;Database=bifrost_default_parity_probe");
        using var serverProvider = serverServices.BuildServiceProvider();
        var serverKestrel = serverProvider.GetRequiredService<IOptions<KestrelServerOptions>>().Value;
        await Assert.That(serverKestrel.Limits.Http2.MaxStreamsPerConnection >= 1024).IsTrue()
            .Because("AddBifrostServer must raise Kestrel Http2.MaxStreamsPerConnection to at least 1024 by default.");

        var sdkServices = new ServiceCollection();
        sdkServices.AddBifrostHandlerSdk();
        using var sdkProvider = sdkServices.BuildServiceProvider();
        var sdkKestrel = sdkProvider.GetRequiredService<IOptions<KestrelServerOptions>>().Value;
        await Assert.That(sdkKestrel.Limits.Http2.MaxStreamsPerConnection >= 1024).IsTrue()
            .Because("AddBifrostHandlerSdk must raise Kestrel Http2.MaxStreamsPerConnection to at least 1024 by default.");

        using var http2Client = BifrostClient.CreateHttp2Client(new Uri("https://localhost:5001"));
        await Assert.That(http2Client.DefaultRequestVersion).IsEqualTo(HttpVersion.Version20)
            .Because("BifrostClient.CreateHttp2Client must configure HTTP/2 request version.");
        await Assert.That(http2Client.DefaultVersionPolicy).IsEqualTo(HttpVersionPolicy.RequestVersionExact)
            .Because("BifrostClient.CreateHttp2Client must enforce exact HTTP/2 version negotiation.");
    }

    /// <summary>Benchmarks carry zero forbidden fast-path opt-out assignments or hardcoded sub-1024 HTTP/2 stream caps, with broken controls.</summary>
    [Test]
    public async Task Benchmarks_ContainNoOptOutTogglesOrSub1024Http2StreamCaps_WithBrokenControls()
    {
        var benchFiles = RepoTree.Files("benchmarks", "*.cs");
        await Assert.That(benchFiles).IsNotEmpty();

        var toggleHits = RepoTree.Grep(benchFiles, ForbiddenOptOutAssignmentPattern, SourceText.StripCSharpCommentsAndStrings);
        await Assert.That(toggleHits).IsEmpty()
            .Because($"benchmarks/ must not assign removed or opt-out fast-path toggles:\n{RepoTree.Format(toggleHits)}");

        var streamCapHits = RepoTree.Grep(benchFiles, Sub1024KestrelHttp2StreamsPattern, SourceText.StripCSharpCommentsAndStrings);
        await Assert.That(streamCapHits).IsEmpty()
            .Because($"benchmarks/ must not hardcode sub-1024 MaxStreamsPerConnection overrides:\n{RepoTree.Format(streamCapHits)}");

        await Assert.That(ForbiddenOptOutAssignmentPattern.IsMatch("options.EnableFusedStepSession = false;")).IsTrue();
        await Assert.That(Sub1024KestrelHttp2StreamsPattern.IsMatch("kestrel.Limits.Http2.MaxStreamsPerConnection = 128;")).IsTrue();
        await Assert.That(Sub1024KestrelHttp2StreamsPattern.IsMatch("kestrel.Limits.Http2.MaxStreamsPerConnection = 1024;")).IsFalse();
    }
}
