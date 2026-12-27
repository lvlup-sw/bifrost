// -----------------------------------------------------------------------
// <copyright file="PortableProgramCacheTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Diagnostics.Metrics;
using System.Text.Json;
using Bifrost.Execution.Portable;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests.Portable;

/// <summary>
/// Tests of the cache of compiled programs (task 2.8, DR-4): one compile for concurrent misses, a warm lookup that
/// allocates nothing, byte limits for the host and the tenant, and no eviction of a plan in use.
/// </summary>
[Bifrost.Conventions.LockWaitTimingControl]
public sealed class PortableProgramCacheTests
{
    private const int Misses = 500;
    private const int Rounds = 200;

    private static readonly AsyncLocal<object?> Marker = new();

    private static (string Instrument, double Threshold) EvictionRule()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
        {
            directory = directory.Parent;
        }

        string path = Path.Combine(directory?.FullName ?? throw new InvalidOperationException("The repository root was not found."), "docs", "operations", "portable-alerts.json");
        using var document = JsonDocument.Parse(File.ReadAllText(path));
        var rule = document.RootElement.GetProperty("rules").EnumerateArray()
            .Single(static item => item.GetProperty("name").GetString() == "ProgramCacheEvictions");
        string instrument = rule.GetProperty("instrument").GetString()
            ?? throw new InvalidOperationException("The ProgramCacheEvictions rule has no instrument string.");
        return (instrument, rule.GetProperty("threshold").GetDouble());
    }

    private static readonly PortableProgramCacheLimits Roomy = new(1L << 30, 1L << 30);

    /// <summary>Tests that 500 concurrent misses on one key compile the program once and give every caller the same functions.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ConcurrentMisses_CompileOnce()
    {
        var waitLimit = TimeSpan.FromSeconds(15);
        using var start = new ManualResetEventSlim(false);
        using var entered = new ManualResetEventSlim(false);
        using var release = new ManualResetEventSlim(false);
        int calling = 0;
        var cache = new PortableProgramCache(
            Roomy,
            compiled =>
            {
                entered.Set();
                if (!release.Wait(waitLimit))
                {
                    throw new TimeoutException("Timed out waiting for compile release.");
                }

                return new PortableFunctions(compiled);
            });
        var service = Service("once", 3);
        var key = Key("tenant-a", service);
        var tasks = Enumerable.Range(0, Misses).Select(_ => Task.Factory.StartNew(
            () =>
            {
                if (!start.Wait(waitLimit))
                {
                    throw new TimeoutException("Timed out waiting for concurrent miss start signal.");
                }

                Interlocked.Increment(ref calling);
                using var lease = cache.Acquire(key, service);
                return lease.Functions;
            },
            CancellationToken.None,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default)).ToArray();

        PortableFunctions[] results;
        try
        {
            start.Set();
            await Assert.That(entered.Wait(waitLimit)).IsTrue();
            await Assert.That(SpinWait.SpinUntil(() => Volatile.Read(ref calling) == Misses, waitLimit)).IsTrue();
            for (int yield = 0; yield < 200; yield++)
            {
                Thread.Yield();
            }

            release.Set();
            results = await Task.WhenAll(tasks);
        }
        finally
        {
            start.Set();
            release.Set();
        }

        await Assert.That(cache.Compiles).IsEqualTo(1L);
        await Assert.That(results.Distinct().Count()).IsEqualTo(1);
        await Assert.That(cache.Count).IsEqualTo(1);
    }

    /// <summary>Tests that a failed compile caches nothing, so that the next call compiles again.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task FailedCompile_IsNotCached()
    {
        int attempts = 0;
        var cache = new PortableProgramCache(
            Roomy,
            compiled =>
            {
                if (Interlocked.Increment(ref attempts) == 1)
                {
                    throw new PortablePlanException("simulated transient plan refusal");
                }

                return new PortableFunctions(compiled);
            });
        var service = Service("bad", 2);
        var key = Key("tenant-a", service);

        await Assert.That(() => cache.Acquire(key, service)).Throws<PortablePlanException>();
        await Assert.That(cache.Count).IsEqualTo(0);
        await Assert.That(cache.HostBytes).IsEqualTo(0L);
        await Assert.That(cache.TryAcquire(key, out _)).IsFalse();

        using var recovered = cache.Acquire(key, service);
        await Assert.That(recovered.Functions).IsNotNull();
        await Assert.That(attempts).IsEqualTo(2);
        await Assert.That(cache.Count).IsEqualTo(1);
    }

    /// <summary>Tests that a hit after the first call allocates nothing and does not compile.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task WarmLookup_AllocatesNothing()
    {
        var cache = new PortableProgramCache(Roomy);
        var service = Service("warm", 3);
        var key = Key("tenant-a", service);
        cache.Acquire(key, service).Dispose();
        for (int round = 0; round < Rounds; round++)
        {
            Probe(cache, key);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int round = 0; round < Rounds; round++)
        {
            Probe(cache, key);
        }

        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0L);
        await Assert.That(cache.Compiles).IsEqualTo(1L);
    }

    /// <summary>Tests that the bytes of a tenant stay within its limit, and that the oldest entry without a lease is evicted first.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task TenantLimit_EvictsTheOldestEntryWithoutALease()
    {
        var first = Service("t1", 2);
        long size = SizeOf(first);
        var cache = new PortableProgramCache(new PortableProgramCacheLimits(size * 10, size * 2));
        var second = Service("t2", 2);
        var third = Service("t3", 2);
        var other = Service("t4", 2);

        cache.Acquire(Key("a", first), first).Dispose();
        cache.Acquire(Key("a", second), second).Dispose();
        cache.Acquire(Key("a", third), third).Dispose();
        cache.Acquire(Key("b", other), other).Dispose();

        await Assert.That(cache.BytesOf("a")).IsLessThanOrEqualTo(size * 2);
        await Assert.That(cache.TryAcquire(Key("a", first), out _)).IsFalse();
        await Assert.That(Has(cache, Key("a", second))).IsTrue();
        await Assert.That(Has(cache, Key("a", third))).IsTrue();
        await Assert.That(Has(cache, Key("b", other))).IsTrue();
    }

    /// <summary>
    /// Tests that the alert rule ProgramCacheEvictions has an instrument that moves: two programs that fit add nothing, and
    /// a third that forces out the oldest adds one. Only a measurement that is recorded in the async flow of the test counts.
    /// </summary>
    /// <remarks>Broken control, run by hand: with the counter taken out of the eviction loop, the count stays zero and the test fails.</remarks>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AnEviction_RaisesTheCounterOfTheAlertRule()
    {
        var rule = EvictionRule();
        await Assert.That(rule.Instrument).IsEqualTo(PortableProgramCache.EvictionsName);
        long counted = 0;
        var mine = new object();
        Marker.Value = mine;
        using var listener = new MeterListener();
        listener.InstrumentPublished = static (instrument, meterListener) =>
        {
            if (instrument.Name == PortableProgramCache.EvictionsName)
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, value, _, _) =>
        {
            if (ReferenceEquals(Marker.Value, mine))
            {
                Interlocked.Add(ref counted, value);
            }
        });
        listener.Start();

        var first = Service("e1", 2);
        long size = SizeOf(first);
        var cache = new PortableProgramCache(new PortableProgramCacheLimits(size * 10, size * 2));
        var second = Service("e2", 2);
        var third = Service("e3", 2);
        cache.Acquire(Key("a", first), first).Dispose();
        await Task.Delay(5);
        cache.Acquire(Key("a", second), second).Dispose();
        await Assert.That(Interlocked.Read(ref counted)).IsEqualTo(0L);

        cache.Acquire(Key("a", third), third).Dispose();
        await Assert.That((double)Interlocked.Read(ref counted)).IsGreaterThan(rule.Threshold);
    }

    /// <summary>Tests that the bytes of all tenants stay within the limit of the host.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task HostLimit_HoldsAcrossTenants()
    {
        var sample = Service("h0", 2);
        long size = SizeOf(sample);
        var cache = new PortableProgramCache(new PortableProgramCacheLimits(size * 3, size * 2));
        for (int index = 0; index < 12; index++)
        {
            var service = Service("h" + index, 2);
            cache.Acquire(Key("tenant-" + (index % 4), service), service).Dispose();
            await Assert.That(cache.HostBytes).IsLessThanOrEqualTo(size * 3);
            foreach (var tenant in Enumerable.Range(0, 4))
            {
                await Assert.That(cache.BytesOf("tenant-" + tenant)).IsLessThanOrEqualTo(size * 2);
            }
        }

        await Assert.That(cache.Count).IsLessThanOrEqualTo(3);
    }

    /// <summary>Tests that an entry with a lease is never evicted, and that a program that cannot fit is used but not cached.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task PlanInUse_IsNeverEvicted()
    {
        var first = Service("p1", 2);
        long size = SizeOf(first);
        var cache = new PortableProgramCache(new PortableProgramCacheLimits(size, size));
        var second = Service("p2", 2);
        var firstKey = Key("a", first);

        using (var held = cache.Acquire(firstKey, first))
        {
            using var overflow = cache.Acquire(Key("a", second), second);
            await Assert.That(overflow.Functions).IsNotNull();
            await Assert.That(Has(cache, firstKey)).IsTrue();
            await Assert.That(Has(cache, Key("a", second))).IsFalse();
            await Assert.That(cache.HostBytes).IsLessThanOrEqualTo(size);
            await Assert.That(held.Functions).IsNotNull();
        }

        cache.Acquire(Key("a", second), second).Dispose();
        await Assert.That(Has(cache, Key("a", second))).IsTrue();
        await Assert.That(Has(cache, firstKey)).IsFalse();
        await Assert.That(cache.HostBytes).IsLessThanOrEqualTo(size);
    }

    /// <summary>
    /// Tests that an eviction passes over the oldest entry when it holds a lease and takes the oldest entry without one,
    /// under limits that force an eviction. The pinned bytes stay counted against the limits.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Eviction_SkipsAPinnedOldestEntry()
    {
        var first = Service("e1", 2);
        long size = SizeOf(first);
        var cache = new PortableProgramCache(new PortableProgramCacheLimits(size * 2, size * 2));
        var second = Service("e2", 2);
        var third = Service("e3", 2);

        using (var held = cache.Acquire(Key("a", first), first))
        {
            cache.Acquire(Key("a", second), second).Dispose();
            cache.Acquire(Key("a", third), third).Dispose();

            await Assert.That(Has(cache, Key("a", first))).IsTrue();
            await Assert.That(Has(cache, Key("a", second))).IsFalse();
            await Assert.That(Has(cache, Key("a", third))).IsTrue();
            await Assert.That(cache.BytesOf("a")).IsLessThanOrEqualTo(size * 2);
            await Assert.That(held.Functions).IsNotNull();
        }
    }

    /// <summary>Tests that a second dispose of one lease does not move the pin count below zero, so the entry stays usable and can still be evicted.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ASecondDispose_DoesNotMoveThePinCountBelowZero()
    {
        var first = Service("d1", 2);
        long size = SizeOf(first);
        var cache = new PortableProgramCache(new PortableProgramCacheLimits(size, size));
        var second = Service("d2", 2);
        var lease = cache.Acquire(Key("a", first), first);
        lease.Dispose();
        lease.Dispose();

        await Assert.That(Has(cache, Key("a", first))).IsTrue();
        cache.Acquire(Key("a", second), second).Dispose();
        await Assert.That(Has(cache, Key("a", first))).IsFalse();
        await Assert.That(Has(cache, Key("a", second))).IsTrue();
        await Assert.That(cache.HostBytes).IsLessThanOrEqualTo(size);
    }

    /// <summary>Tests that a key with another tenant or another semantics version is a different entry.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Key_SeparatesTenantAndSemantics()
    {
        var cache = new PortableProgramCache(Roomy);
        var service = Service("keys", 2);
        var one = Key("a", service);
        cache.Acquire(one, service).Dispose();

        await Assert.That(Has(cache, one)).IsTrue();
        await Assert.That(Has(cache, one with { Tenant = "b" })).IsFalse();
        await Assert.That(Has(cache, one with { Semantics = PortableProgramCache.SemanticsVersion + 1 })).IsFalse();
        await Assert.That(() => cache.Acquire(one with { Digest = "other" }, service)).Throws<ArgumentException>();
    }

    private static void Probe(PortableProgramCache cache, in PortableProgramKey key)
    {
        if (!cache.TryAcquire(key, out var lease))
        {
            throw new InvalidOperationException("The program is not cached.");
        }

        lease.Dispose();
    }

    private static bool Has(PortableProgramCache cache, in PortableProgramKey key)
    {
        if (!cache.TryAcquire(key, out var lease))
        {
            return false;
        }

        lease.Dispose();
        return true;
    }

    private static long SizeOf(CompiledService service) => new PortableFunctions(service).RetainedBytes;

    private static PortableProgramKey Key(string tenant, CompiledService service) =>
        new(tenant, service.Digest, PortableProgramCache.SemanticsVersion);

    private static CompiledService Service(string name, int nodes)
    {
        string document = PortableEvaluatorTests.CounterDocument(nodes).Replace("\"serviceKey\":\"counter\"", "\"serviceKey\":\"" + name + "\"", StringComparison.Ordinal);
        var compilation = ServiceCompiler.CompileJson(document);
        return compilation.Service ?? throw new InvalidOperationException(string.Join("; ", compilation.Diagnostics));
    }
}
