// =============================================================================
// <copyright file="RedisBackendTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

using Bifrost.Infrastructure.Selection;

using StackExchange.Redis;

using ZiggyCreatures.Caching.Fusion;

namespace Bifrost.Caching.Fusion.Tests;

/// <summary>
/// The package against a real RESP server. Each derived class names the environment variable that
/// holds a disposable server's connection string; <c>scripts/ci/durable-validation.sh</c> starts
/// Redis 8, Valkey 8 and Dragonfly 2.1 and sets all three. A class is skipped when its variable is unset.
/// </summary>
/// <remarks>
/// <para>
/// Every test uses its own service name and key prefix, so the servers need no flushing between tests.
/// </para>
/// </remarks>
[Property("Category", "Integration")]
[NotInParallel(nameof(RedisBackendTests))]
[Bifrost.Conventions.LockWaitTimingControl]
public abstract class RedisBackendTests
{
    private static readonly TimeSpan Eventually = TimeSpan.FromSeconds(15);

    protected abstract string ConnectionVariable { get; }

    private string ConnectionString => Environment.GetEnvironmentVariable(ConnectionVariable)!;

    [Test]
    public async Task Handshake_DefaultsToResp3_AndHonoursResp2()
    {
        var service = NewService();
        await using var resp3 = await ConnectionMultiplexer.ConnectAsync(
            SharedRedisConnection.BuildConfiguration(ConnectionString, new BifrostFusionCacheOptions { ServiceName = service }, "probe"));
        await using var resp2 = await ConnectionMultiplexer.ConnectAsync(
            SharedRedisConnection.BuildConfiguration(
                ConnectionString,
                new BifrostFusionCacheOptions { ServiceName = service, Protocol = RedisProtocol.Resp2 },
                "probe"));

        await Assert.That(resp3.GetServers()[0].Protocol).IsEqualTo(RedisProtocol.Resp3);
        await Assert.That(resp2.GetServers()[0].Protocol).IsEqualTo(RedisProtocol.Resp2);
        await Assert.That(await resp3.GetDatabase().PingAsync()).IsLessThan(TimeSpan.FromSeconds(1));
        await Assert.That(await resp2.GetDatabase().PingAsync()).IsLessThan(TimeSpan.FromSeconds(1));
    }

    /// <remarks>
    /// The backplane's pub/sub runs on the same multiplexer; RESP3 carries it on the interactive
    /// connection, RESP2 needs a second socket from the same multiplexer, so one or two clients carry the name.
    /// </remarks>
    [Test]
    public async Task OneRegistration_OpensOneConnectionForL2BackplaneAndLocker()
    {
        var service = NewService();
        await using var node = BuildNode(service, options => options.EnableDistributedLocker = true);
        var cache = node.GetRequiredService<HybridCache>();
        await cache.SetAsync("one-connection", "value");
        await cache.GetOrCreateAsync("one-connection-miss", static _ => ValueTask.FromResult("created"));

        await using var admin = await ConnectAdminAsync();
        var named = await CountClientsAsync(admin, $"bifrost:{service}:cache");

        await Assert.That(named).IsGreaterThanOrEqualTo(1);
        await Assert.That(named).IsLessThanOrEqualTo(2);
    }

    /// <remarks>RedisCache disposes the multiplexer its factory returned; the backplane on node A shares it.</remarks>
    [Test]
    public async Task DisposingOneConsumer_LeavesTheSharedConnectionOpenForTheOthers()
    {
        var service = NewService();
        await using var first = BuildNode(service);
        await using var second = BuildNode(service);
        var a = first.GetRequiredService<IFusionCache>();
        var b = second.GetRequiredService<IFusionCache>();
        await a.SetAsync("survivor", "v1");
        var shared = await first.GetRequiredKeyedService<SharedRedisConnection>(FusionCacheServiceCollectionExtensions.CacheConnectionKey).GetAsync();
        await Assert.That(await WaitUntilAsync(() => Task.FromResult(shared.IsConnected))).IsTrue();

        var l2 = first.GetRequiredService<Microsoft.Extensions.Caching.Distributed.IDistributedCache>();
        await l2.GetAsync("touch");
        ((IDisposable)l2).Dispose();

        await Assert.That(shared.IsConnected).IsTrue();
        await Assert.That(await shared.GetDatabase().PingAsync()).IsLessThan(TimeSpan.FromSeconds(1));
        await Assert.That(await WaitUntilAsync(async () => await b.TryGetAsync<string>("survivor") is { HasValue: true, Value: "v1" })).IsTrue();
    }

    /// <remarks>The test never resolves the connection itself: only the cache, backplane and locker do.</remarks>
    [Test]
    public async Task DisposingTheContainer_ClosesTheConnectionItOpened()
    {
        var service = NewService();
        await using var admin = await ConnectAdminAsync();
        var name = $"bifrost:{service}:cache";

        var node = BuildNode(service, options => options.EnableDistributedLocker = true);
        await node.GetRequiredService<HybridCache>().SetAsync("owned", "value");
        await Assert.That(await WaitUntilAsync(async () => await CountClientsAsync(admin, name) > 0)).IsTrue();

        await node.DisposeAsync();

        await Assert.That(await WaitUntilAsync(async () => await CountClientsAsync(admin, name) == 0)).IsTrue();
    }

    /// <remarks>RedisCache's forced reconnect closes the multiplexer and calls the factory again.</remarks>
    [Test]
    public async Task ForceReconnectSwitch_GivesRedisCacheAReplaceableConnection_AndKeepsTheBackplaneShared()
    {
        var service = NewService();
        AppContext.SetSwitch(FusionCacheServiceCollectionExtensions.RedisCacheForceReconnectSwitch, true);
        ServiceProvider node;
        try
        {
            node = BuildNode(service);
        }
        finally
        {
            AppContext.SetSwitch(FusionCacheServiceCollectionExtensions.RedisCacheForceReconnectSwitch, false);
        }

        await using (node)
        {
            var redis = node.GetRequiredService<Microsoft.Extensions.Options.IOptions<Microsoft.Extensions.Caching.StackExchangeRedis.RedisCacheOptions>>().Value;
            var backplane = node.GetRequiredService<Microsoft.Extensions.Options.IOptions<ZiggyCreatures.Caching.Fusion.Backplane.StackExchangeRedis.RedisBackplaneOptions>>().Value;

            await using var first = await redis.ConnectionMultiplexerFactory!();
            first.Close();
            await using var second = await redis.ConnectionMultiplexerFactory!();
            var shared = await backplane.ConnectionMultiplexerFactory!();

            await Assert.That(first).IsNotSameReferenceAs(second);
            await Assert.That(first.IsConnected).IsFalse();
            await Assert.That(await second.GetDatabase().PingAsync()).IsLessThan(TimeSpan.FromSeconds(1));
            await Assert.That(await shared.GetDatabase().PingAsync()).IsLessThan(TimeSpan.FromSeconds(1));
        }
    }

    /// <remarks>
    /// With fail-safe on, FusionCache keeps the entry physically until FailSafeMaxDuration so it can
    /// serve it stale; it is logically expired after Expiration either way.
    /// </remarks>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task L2Entries_AreHashesWithTheRequestedTimeToLive(bool failSafe)
    {
        var service = NewService();
        await using var node = BuildNode(service, options =>
        {
            options.EnableFailSafe = failSafe;
            options.FailSafeMaxDuration = TimeSpan.FromHours(1);
        });
        var cache = node.GetRequiredService<HybridCache>();
        var key = "ttl-" + Guid.NewGuid().ToString("N");

        await cache.SetAsync(key, "value", new HybridCacheEntryOptions { Expiration = TimeSpan.FromMinutes(10) });

        await using var admin = await ConnectAdminAsync();
        var redisKey = await WaitForKeyAsync(admin, $"*{key}*");
        await Assert.That(redisKey.HasValue).IsTrue();
        var db = admin.GetDatabase();
        var type = await db.KeyTypeAsync(redisKey!.Value);
        var ttl = await db.KeyTimeToLiveAsync(redisKey.Value);

        await Assert.That(type).IsEqualTo(RedisType.Hash);
        await Assert.That(await db.HashExistsAsync(redisKey.Value, "data")).IsTrue();
        await Assert.That(ttl).IsNotNull();

        var physical = failSafe ? TimeSpan.FromHours(1) : TimeSpan.FromMinutes(10);
        await Assert.That(ttl!.Value).IsGreaterThan(physical - TimeSpan.FromMinutes(1));
        await Assert.That(ttl.Value).IsLessThanOrEqualTo(physical + TimeSpan.FromSeconds(10));
    }

    [Test]
    public async Task HybridBeliefStore_EntriesOutliveTheCacheDefaultDuration()
    {
        var service = NewService();
        await using var node = BuildNode(service, options => options.DefaultDuration = TimeSpan.FromMinutes(15));
        using var store = new HybridBeliefStore(node.GetRequiredService<HybridCache>(), NullLogger<HybridBeliefStore>.Instance);
        var agent = "agent-" + Guid.NewGuid().ToString("N");

        await store.UpdateBeliefAsync(agent, "Reasoning", success: true);

        await using var admin = await ConnectAdminAsync();
        var beliefKey = await WaitForKeyAsync(admin, $"*belief:{agent.Length}:{agent}:Reasoning*");
        await Assert.That(beliefKey.HasValue).IsTrue();
        var ttl = await admin.GetDatabase().KeyTimeToLiveAsync(beliefKey!.Value);
        await Assert.That(ttl).IsNotNull();
        await Assert.That(ttl!.Value).IsGreaterThan(TimeSpan.FromDays(300));
    }

    [Test]
    public async Task Backplane_InvalidatesTheOtherNodesL1()
    {
        var service = NewService();
        await using var first = BuildNode(service);
        await using var second = BuildNode(service);
        var a = first.GetRequiredService<IFusionCache>();
        var b = second.GetRequiredService<IFusionCache>();

        await a.SetAsync("shared", "v1");
        await Assert.That(await WaitUntilAsync(async () => await b.TryGetAsync<string>("shared") is { HasValue: true, Value: "v1" })).IsTrue();

        await a.SetAsync("shared", "v2");

        await Assert.That(await WaitUntilAsync(async () => await b.TryGetAsync<string>("shared") is { HasValue: true, Value: "v2" })).IsTrue();
    }

    /// <remarks>
    /// Background L2 operations are off: the second node re-reads L2 after it gets the lock, so the
    /// first node's write must have landed before it releases the lock.
    /// </remarks>
    [Test]
    public async Task DistributedLocker_RunsOneFactoryAcrossNodes()
    {
        var service = NewService();
        await using var first = BuildNode(service, Locked);
        await using var second = BuildNode(service, Locked);
        var caches = new[] { first.GetRequiredService<IFusionCache>(), second.GetRequiredService<IFusionCache>() };
        var factoryRuns = 0;

        var calls = Enumerable.Range(0, 20).Select(i => caches[i % 2].GetOrSetAsync<string>(
            "expensive",
            async (_, ct) =>
            {
                Interlocked.Increment(ref factoryRuns);
                await Task.Delay(TimeSpan.FromMilliseconds(300), ct);
                return "computed";
            }).AsTask());
        var results = await Task.WhenAll(calls);

        await Assert.That(results.All(static r => r == "computed")).IsTrue();
        await Assert.That(factoryRuns).IsEqualTo(1);

        static void Locked(BifrostFusionCacheOptions options)
        {
            options.EnableDistributedLocker = true;
            options.AllowBackgroundDistributedCacheOperations = false;
        }
    }

    /// <remarks>Drops the connections with the legacy <c>CLIENT KILL ip:port</c> form, which every RESP server here supports.</remarks>
    [Test]
    public async Task DroppedConnections_RecoverL2AndBackplane()
    {
        var service = NewService();
        await using var first = BuildNode(service);
        await using var second = BuildNode(service);
        var a = first.GetRequiredService<IFusionCache>();
        var b = second.GetRequiredService<IFusionCache>();
        await a.SetAsync("recover", "before");
        await Assert.That(await WaitUntilAsync(async () => await b.TryGetAsync<string>("recover") is { HasValue: true, Value: "before" })).IsTrue();

        await using (var admin = await ConnectAdminAsync())
        {
            foreach (var address in await ClientsAsync(admin, $"bifrost:{service}:cache", "addr"))
            {
                await admin.GetServers()[0].ExecuteAsync("CLIENT", "KILL", address);
            }
        }

        await Assert.That(await WaitUntilAsync(async () =>
        {
            await a.SetAsync("recover", "after");
            return await b.TryGetAsync<string>("recover") is { HasValue: true, Value: "after" };
        })).IsTrue();
        await Assert.That(await WaitUntilAsync(async () =>
        {
            await using var third = BuildNode(service);
            return await third.GetRequiredService<IFusionCache>().TryGetAsync<string>("recover") is { HasValue: true, Value: "after" };
        })).IsTrue();
    }

    private static string NewService() => "t" + Guid.NewGuid().ToString("N")[..12];

    private static async Task<int> CountClientsAsync(IConnectionMultiplexer admin, string name) =>
        (await ClientsAsync(admin, name)).Count;

    private static async Task<List<string>> ClientsAsync(IConnectionMultiplexer admin, string name, string field = "id")
    {
        var list = (string?)await admin.GetServers()[0].ExecuteAsync("CLIENT", "LIST") ?? string.Empty;
        var ids = new List<string>();
        foreach (var line in list.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var fields = line.Split(' ')
                .Select(static field => field.Split('=', 2))
                .Where(static pair => pair.Length == 2)
                .ToDictionary(static pair => pair[0], static pair => pair[1], StringComparer.Ordinal);
            if (fields.TryGetValue("name", out var clientName) && clientName == name && fields.TryGetValue(field, out var id))
            {
                ids.Add(id);
            }
        }

        return ids;
    }

    /// <remarks>A <see cref="RedisException"/> means the connection is still recovering, so the condition is retried.</remarks>
    private static async Task<bool> WaitUntilAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow + Eventually;
        while (DateTime.UtcNow < deadline)
        {
            try
            {
                if (await condition())
                {
                    return true;
                }
            }
            catch (RedisException)
            {
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100));
        }

        return await condition();
    }

    private async Task<ConnectionMultiplexer> ConnectAdminAsync()
    {
        var configuration = ConfigurationOptions.Parse(ConnectionString);
        configuration.AllowAdmin = true;
        configuration.ClientName = "bifrost-test-admin";
        return await ConnectionMultiplexer.ConnectAsync(configuration);
    }

    private async Task<RedisKey?> WaitForKeyAsync(IConnectionMultiplexer admin, string pattern)
    {
        RedisKey? found = null;
        await WaitUntilAsync(async () =>
        {
            await foreach (var key in admin.GetServers()[0].KeysAsync(pattern: pattern))
            {
                found = key;
                return true;
            }

            return false;
        });
        return found;
    }

    /// <remarks>Generous L2 timeouts keep a slow CI host from turning a test into a timeout test.</remarks>
    private ServiceProvider BuildNode(string service, Action<BifrostFusionCacheOptions>? configure = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddBifrostFusionCache(options =>
        {
            options.RedisConnectionString = ConnectionString;
            options.ServiceName = service;
            options.CacheKeyPrefix = service + ":";
            options.JitterMaxDuration = TimeSpan.Zero;
            options.DistributedCacheSoftTimeout = TimeSpan.FromSeconds(2);
            options.DistributedCacheHardTimeout = TimeSpan.FromSeconds(5);
            configure?.Invoke(options);
        });
        return services.BuildServiceProvider();
    }
}

/// <summary>Redis 8.</summary>
[InheritsTests]
[RedisBackendRequired("BIFROST_REDIS_TEST_CONN")]
public sealed class RedisServerTests : RedisBackendTests
{
    protected override string ConnectionVariable => "BIFROST_REDIS_TEST_CONN";
}

/// <summary>Valkey 8.</summary>
[InheritsTests]
[RedisBackendRequired("BIFROST_VALKEY_TEST_CONN")]
public sealed class ValkeyServerTests : RedisBackendTests
{
    protected override string ConnectionVariable => "BIFROST_VALKEY_TEST_CONN";
}

/// <summary>Dragonfly 2.1.</summary>
[InheritsTests]
[RedisBackendRequired("BIFROST_DRAGONFLY_TEST_CONN")]
public sealed class DragonflyServerTests : RedisBackendTests
{
    protected override string ConnectionVariable => "BIFROST_DRAGONFLY_TEST_CONN";
}

/// <summary>Skips a backend class whose connection variable is unset.</summary>
/// <param name="variable">The environment variable holding the server's connection string.</param>
[AttributeUsage(AttributeTargets.Class)]
public sealed class RedisBackendRequiredAttribute(string variable)
    : SkipAttribute($"Set {variable} to a disposable RESP server")
{
    /// <inheritdoc/>
    public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
        Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(variable)));
}
