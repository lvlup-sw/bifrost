// =============================================================================
// <copyright file="HybridStepExecutionLedgerTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Abstractions;
using Bifrost.Infrastructure.ExecutionLedgers;
using Bifrost.Infrastructure.Extensions;

using MemoryPack;

using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;

namespace Bifrost.Infrastructure.Tests.ExecutionLedgers;

[Property("Category", "Unit")]
public sealed partial class HybridStepExecutionLedgerTests
{
    [Test]
    public async Task HybridStepExecutionLedger_CachesAndRetrievesAcrossInstances()
    {
        var services = new ServiceCollection();
        services.AddHybridCache();
        using var sp = services.BuildServiceProvider();
        var hybridCache = sp.GetRequiredService<HybridCache>();

        var ledger1 = new HybridStepExecutionLedger(hybridCache, NullLogger<HybridStepExecutionLedger>.Instance);
        var ledger2 = new HybridStepExecutionLedger(hybridCache, NullLogger<HybridStepExecutionLedger>.Instance);

        var hash = ledger1.ComputeInputHash(new JsonInput("alpha", 1));
        await ledger1.CacheResultAsync("step-x", hash, new JsonOutput("done", 42), TimeSpan.FromMinutes(5), CancellationToken.None);

        var hit = await ledger2.TryGetCachedResultAsync<JsonOutput>("step-x", hash, CancellationToken.None);
        var miss = await ledger2.TryGetCachedResultAsync<JsonOutput>("step-y", hash, CancellationToken.None);

        await Assert.That(hit).IsEqualTo(new JsonOutput("done", 42));
        await Assert.That(miss).IsNull();
    }

    [Test]
    public async Task HybridStepExecutionLedger_ComputeInputHash_IsDeterministicAndDistinguishesInputs()
    {
        var services = new ServiceCollection();
        services.AddHybridCache();
        using var sp = services.BuildServiceProvider();
        var hybridCache = sp.GetRequiredService<HybridCache>();

        var ledger = new HybridStepExecutionLedger(hybridCache, NullLogger<HybridStepExecutionLedger>.Instance);

        var h1 = ledger.ComputeInputHash(new JsonInput("a", 1));
        var h2 = ledger.ComputeInputHash(new JsonInput("a", 1));
        var h3 = ledger.ComputeInputHash(new JsonInput("b", 1));

        await Assert.That(h1).IsEqualTo(h2);
        await Assert.That(h1).IsNotEqualTo(h3);
    }

    [Test]
    public async Task HybridStepExecutionLedger_InvalidArguments_ThrowExpectedExceptions()
    {
        var services = new ServiceCollection();
        services.AddHybridCache();
        using var sp = services.BuildServiceProvider();
        var hybridCache = sp.GetRequiredService<HybridCache>();

        var ledger = new HybridStepExecutionLedger(hybridCache, NullLogger<HybridStepExecutionLedger>.Instance);

        await Assert.That(() => ledger.TryGetCachedResultAsync<JsonOutput>(" ", "hash", CancellationToken.None).AsTask())
            .Throws<ArgumentException>();
        await Assert.That(() => ledger.CacheResultAsync("step", " ", new JsonOutput("v", 1), null, CancellationToken.None))
            .Throws<ArgumentException>();
        await Assert.That(() => ledger.CacheResultAsync<JsonOutput>("step", "hash", null!, null, CancellationToken.None))
            .Throws<ArgumentNullException>();
        await Assert.That(() => ledger.ComputeInputHash<JsonInput>(null!))
            .Throws<ArgumentNullException>();
    }

    [Test]
    public async Task InMemoryStepExecutionLedger_WithHybridCacheSeam_SharesAcrossInstancesAndRespectsTtl()
    {
        var services = new ServiceCollection();
        services.AddHybridCache();
        using var sp = services.BuildServiceProvider();
        var hybridCache = sp.GetRequiredService<HybridCache>();

        var timeProvider = new FakeTimeProvider();
        var ledger1 = new InMemoryStepExecutionLedger(
            timeProvider,
            Options.Create(new StepExecutionLedgerOptions()),
            NullLogger<InMemoryStepExecutionLedger>.Instance,
            hybridCache);
        var ledger2 = new InMemoryStepExecutionLedger(
            timeProvider,
            Options.Create(new StepExecutionLedgerOptions()),
            NullLogger<InMemoryStepExecutionLedger>.Instance,
            hybridCache);

        var payload = new PackedOutput { Value = "from-l1" };
        await ledger1.CacheResultAsync("step-l2", "hash-1", payload, TimeSpan.FromMinutes(2), CancellationToken.None);

        // L1 hit on ledger1 completes synchronously.
        var l1Task = ledger1.TryGetCachedResultAsync<PackedOutput>("step-l2", "hash-1", CancellationToken.None);
        await Assert.That(l1Task.IsCompletedSuccessfully).IsTrue();
        await Assert.That((await l1Task)!.Value).IsEqualTo("from-l1");

        // ledger2 misses its L1, fetches from HybridCache L2, and hydrates its L1.
        var fromL2 = await ledger2.TryGetCachedResultAsync<PackedOutput>("step-l2", "hash-1", CancellationToken.None);
        await Assert.That(fromL2).IsNotNull();
        await Assert.That(fromL2!.Value).IsEqualTo("from-l1");

        var hydratedL1Task = ledger2.TryGetCachedResultAsync<PackedOutput>("step-l2", "hash-1", CancellationToken.None);
        await Assert.That(hydratedL1Task.IsCompletedSuccessfully).IsTrue();

        // Advancing FakeTimeProvider past TTL expires both L1 and L2.
        timeProvider.Advance(TimeSpan.FromMinutes(3));
        var expired = await ledger2.TryGetCachedResultAsync<PackedOutput>("step-l2", "hash-1", CancellationToken.None);
        await Assert.That(expired).IsNull();
    }

    [Test]
    public async Task AddHybridStepExecutionLedger_RegistersHybridLedgerInDi()
    {
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddHybridCache();
        services.AddHybridStepExecutionLedger(o => o.ExpireAfterWrite = TimeSpan.FromMinutes(10));

        using var sp = services.BuildServiceProvider();
        var ledger = sp.GetRequiredService<IStepExecutionLedger>();

        await Assert.That(ledger).IsTypeOf<HybridStepExecutionLedger>();
    }

    private sealed record JsonInput(string Key, int Value);

    private sealed record JsonOutput(string Status, int Score);

    [MemoryPackable]
    private sealed partial class PackedOutput
    {
        public string Value { get; init; } = string.Empty;
    }
}
