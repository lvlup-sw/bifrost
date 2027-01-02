// =============================================================================
// <copyright file="ServerCachingSeamsTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Bifrost.Caching.Fusion;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.DependencyInjection;
using ZiggyCreatures.Caching.Fusion;
using ZiggyCreatures.Caching.Fusion.Backplane;

namespace Bifrost.Server.Tests;

/// <summary>
/// Unit, PostgreSQL, and multi-replica RESP integration tests for Layer 2 <c>Bifrost.Server</c>
/// <see cref="HybridCache"/> seams (Class C immutable program/adapter bytes, Class D.1 post-commit
/// pointer invalidation, and Class D.2 external-only <c>:query</c> snapshot caching with strict
/// <c>U-13</c>/<c>U-17</c> internal isolation).
/// </summary>
public sealed class ServerCachingSeamsTests
{
    private const byte LaneRawBinary = 0x01;
    private const string DummyConnectionString = "Host=localhost;Database=bifrost_caching_seams_probe";
    private const string RouteSchemaDigest = "6a25195c1b8faa3e03c8f0fe8addeb5d5ea79d24d13e105cd6707148d20b91ed";
    private const string OrderSchemaDigest = "daf8dbe9cdc4b0b690b3f1d166b1c759f612ab321cadff88f14042553a78f114";

    private static readonly AuthorizeProgramOperation AllowAllPrograms =
        static (_, _, _) => ValueTask.FromResult(true);

    private static readonly JsonSerializerOptions WireOptions = new(JsonSerializerDefaults.Web);

    [Test]
    public async Task AddBifrostServer_WiresOptionalHybridCacheStructurallyWithZeroToggleFlags()
    {
        var withoutCache = new ServiceCollection();
        withoutCache.AddBifrostServer(DummyConnectionString, static opts => opts.UseInsecureDevelopmentDefaults());
        await using (var sp = withoutCache.BuildServiceProvider())
        {
            var registry = sp.GetRequiredService<ProgramRegistry>();
            var deployments = sp.GetRequiredService<ServerDeploymentRegistry>();
            var runtime = sp.GetRequiredService<ServerWorkflowRuntime>();
            await Assert.That(registry.ArtifactCache).IsNull();
            await Assert.That(deployments.Cache).IsNull();
            await Assert.That(runtime.QueryCache).IsNull();
        }

        var withCache = new ServiceCollection();
        withCache.AddBifrostFusionCache();
        withCache.AddBifrostServer(DummyConnectionString, static opts => opts.UseInsecureDevelopmentDefaults());
        await using (var sp = withCache.BuildServiceProvider())
        {
            var registry = sp.GetRequiredService<ProgramRegistry>();
            var deployments = sp.GetRequiredService<ServerDeploymentRegistry>();
            var runtime = sp.GetRequiredService<ServerWorkflowRuntime>();
            var hybridCache = sp.GetRequiredService<HybridCache>();
            await Assert.That(registry.ArtifactCache).IsTypeOf<HybridProgramArtifactCache>();
            await Assert.That(deployments.Cache).IsSameReferenceAs(hybridCache);
            await Assert.That(runtime.QueryCache).IsSameReferenceAs(hybridCache);
        }
    }

    [Test]
    public async Task ClassCAndClassD1_SharePublishedProgramAndAdapterBytes_AndInvalidatePointersPostCommit()
    {
        await using var db = await BifrostServerTests.PrivateDatabase.CreateAsync(RequirePostgresConnection());
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);

        var sharedL2 = new InMemoryBufferDistributedCache();
        var backplaneHub = new InProcessBackplaneHub();
        await using var replica1CacheSp = BuildReplicaCacheProvider(sharedL2, backplaneHub);
        await using var replica2CacheSp = BuildReplicaCacheProvider(sharedL2, backplaneHub);

        var artifactCache1 = new HybridProgramArtifactCache(replica1CacheSp.GetRequiredService<HybridCache>());
        var artifactCache2 = new HybridProgramArtifactCache(replica2CacheSp.GetRequiredService<HybridCache>());

        var registry1 = new ProgramRegistry(dataSource, AllowAllPrograms, artifactCache: artifactCache1);
        var registry2 = new ProgramRegistry(dataSource, AllowAllPrograms, artifactCache: artifactCache2);
        var planner2 = new ServerProgramPlanner(registry2);

        var fixture1 = PortableDeclarationFixtures.Load().Single(static f => f.Name == "signal-reducer/valid");
        var fixture2 = PortableDeclarationFixtures.Load().Single(static f => f.Name == "branch-case/valid");
        var principal = new RemoteJobPrincipal { TenantId = "tenant-cache", ActorId = "publisher-1" };
        var service = new ProgramService(string.Empty, "orders");

        var pub1 = await registry1.PublishAsync(principal, fixture1.Canonical, proved: null, CancellationToken.None);
        var pub2 = await registry1.PublishAsync(principal, fixture2.Canonical, proved: null, CancellationToken.None);
        await Assert.That(pub1).IsTypeOf<ProgramPublishOutcome.Published>();
        await Assert.That(pub2).IsTypeOf<ProgramPublishOutcome.Published>();

        string progKey = HybridProgramArtifactCache.ProgramKey("tenant-cache", fixture1.Digest);
        await Assert.That(sharedL2.GetRawWire(progKey)[0]).IsEqualTo(LaneRawBinary);

        var coldResolved = await planner2.Resolver.ResolvePinnedAsync(
            "tenant-cache",
            "act-1",
            fixture1.Digest,
            CancellationToken.None);
        await Assert.That(coldResolved).IsNotNull();
        await Assert.That(coldResolved!.GraphDigest).IsEqualTo(fixture1.Digest);
        await Assert.That(planner2.Resolver.CatalogReads).IsEqualTo(0L);

        byte[] adapterBytes = BuildCanonicalOrderAdapter();
        var adapterOutcome = await registry1.PublishAdapterAsync(principal, adapterBytes, shapes: null, CancellationToken.None);
        await Assert.That(adapterOutcome).IsTypeOf<SchemaAdapterPublishOutcome.Published>();

        string adptKey = HybridProgramArtifactCache.AdapterKey("tenant-cache", RouteSchemaDigest, OrderSchemaDigest);
        await Assert.That(sharedL2.GetRawWire(adptKey)[0]).IsEqualTo(LaneRawBinary);

        var readAdapter = await registry2.ReadAdapterAsync("tenant-cache", RouteSchemaDigest, OrderSchemaDigest, CancellationToken.None);
        await Assert.That(readAdapter).IsNotNull();
        await Assert.That(readAdapter!.Document.Span.SequenceEqual(adapterBytes)).IsTrue();

        var compiled1 = ProgramRegistry.CompileProgram(fixture1.Canonical)!;
        var compiled2 = ProgramRegistry.CompileProgram(fixture2.Canonical)!;
        var act1 = await registry1.ActivateAsync(
            principal,
            ProgramActivation.For(service, compiled1, "act-v1", expectedDigest: null),
            CancellationToken.None);
        await Assert.That(act1).IsTypeOf<ProgramActivationOutcome.Activated>();

        string workflow1 = compiled1.Graph.Workflows[0].Key.Name;
        var startV1 = await planner2.ResolveStartAsync("tenant-cache", workflow1, CancellationToken.None);
        string resolvedDigestV1 = startV1.Match(static (p, _) => p.GraphDigest, static () => string.Empty, static () => string.Empty);
        await Assert.That(resolvedDigestV1).IsEqualTo(fixture1.Digest);

        var act2 = await registry1.ActivateAsync(
            principal,
            ProgramActivation.For(service, compiled2, "act-v2", expectedDigest: ProgramDigest.From(fixture1.Digest), expectedActivationId: "act-v1"),
            CancellationToken.None);
        await Assert.That(act2).IsTypeOf<ProgramActivationOutcome.Activated>();

        var startAfterSwap = await planner2.Resolver.ResolveStartAsync("tenant-cache", service, CancellationToken.None);
        string resolvedDigestV2 = startAfterSwap.Match(static (p, _) => p.GraphDigest, static () => string.Empty, static () => string.Empty);
        await Assert.That(resolvedDigestV2).IsEqualTo(fixture2.Digest);
    }

    [Test]
    public async Task ClassD1_DeploymentDrain_EvictsCachedDeploymentPointersPostCommit()
    {
        await using var db = await BifrostServerTests.PrivateDatabase.CreateAsync(RequirePostgresConnection());
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);

        var sharedL2 = new InMemoryBufferDistributedCache();
        var backplaneHub = new InProcessBackplaneHub();
        await using var replica1Sp = BuildReplicaServerProvider(db.ConnectionString, sharedL2, backplaneHub);
        await using var replica2CacheSp = BuildReplicaCacheProvider(sharedL2, backplaneHub);

        var deployments1 = replica1Sp.GetRequiredService<ServerDeploymentRegistry>();
        var hybrid2 = replica2CacheSp.GetRequiredService<HybridCache>();

        const string tenant = "tenant-deploy-ptr";
        const string deploymentId = "dep-cache-drain-1";
        await InsertSeedDeploymentRowAsync(dataSource, tenant, deploymentId);

        string deployKey = ServerDeploymentRegistry.DeploymentPointerKey(tenant, deploymentId);
        string tenantKey = ServerDeploymentRegistry.TenantDeploymentsPointerKey(tenant);
        await hybrid2.SetAsync(deployKey, "active-cached-v1");
        await hybrid2.SetAsync(tenantKey, "tenant-list-v1");

        var drained = await deployments1.MarkDrainingAsync(tenant, deploymentId, CancellationToken.None);
        await Assert.That(drained).IsNotNull();
        await Assert.That(drained!.Draining).IsTrue();

        var probeOptions = new HybridCacheEntryOptions
        {
            Flags = HybridCacheEntryFlags.DisableUnderlyingData
                | HybridCacheEntryFlags.DisableLocalCacheWrite
                | HybridCacheEntryFlags.DisableDistributedCacheWrite,
        };
        string? afterDeploy = await hybrid2.GetOrCreateAsync<string?>(
            deployKey,
            static _ => ValueTask.FromResult<string?>(null),
            probeOptions);
        string? afterTenant = await hybrid2.GetOrCreateAsync<string?>(
            tenantKey,
            static _ => ValueTask.FromResult<string?>(null),
            probeOptions);
        await Assert.That(afterDeploy).IsNull();
        await Assert.That(afterTenant).IsNull();
    }

    [Test]
    public async Task ClassD2_ObserveWorkflowState_CollapsesStampede_ReflectsPostCommitMutations_AndIsolatesInternalReads()
    {
        await using var db = await BifrostServerTests.PrivateDatabase.CreateAsync(RequirePostgresConnection());
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddBifrostFusionCache(options =>
        {
            options.JitterMaxDuration = TimeSpan.Zero;
            options.AllowBackgroundDistributedCacheOperations = false;
            options.AllowBackgroundBackplaneOperations = false;
        });
        services.AddBifrostServer(db.ConnectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultHandlerBaseUri = new Uri("http://127.0.0.1:9");
            opts.DefaultPoolCapacity = 8;
            opts.EnableBackgroundRecovery = false;
        });

        await using var sp = services.BuildServiceProvider();
        var runtime = sp.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();

        var program = PortableDeclarationFixtures.Load().Single(static f => f.Name == "signal-reducer/valid");
        var compiled = ProgramRegistry.CompileProgram(program.Canonical)!;
        var workflow = compiled.Graph.Workflows.Single(static w => w.Key.Name == "parent").Key;
        var principal = new RemoteJobPrincipal { TenantId = "tenant-q", ActorId = "publisher-q" };
        var publisher = new ProgramRegistry(
            sp.GetRequiredService<Npgsql.NpgsqlDataSource>(),
            AllowAllPrograms,
            artifactCache: sp.GetRequiredService<ProgramRegistry>().ArtifactCache);
        var pub = await publisher.PublishAsync(principal, program.Canonical, proved: null, CancellationToken.None);
        await Assert.That(pub).IsTypeOf<ProgramPublishOutcome.Published>();
        var act = await publisher.ActivateAsync(
            principal,
            ProgramActivation.For(new ProgramService(string.Empty, "sig-svc"), compiled, "act-q1", expectedDigest: null),
            CancellationToken.None);
        await Assert.That(act).IsTypeOf<ProgramActivationOutcome.Activated>();

        string scope = "scope-cache-1";
        var initialState = MakeOrderStateEnvelope("tenant-q", count: 0);
        var started = await runtime.StartWorkflowAsync(
            "tenant-q",
            new ServerWorkflowStartRequest
            {
                WorkflowName = workflow.Name,
                WorkflowVersion = workflow.Version,
                Scope = scope,
                OperationKey = "op-start-q1",
                InitialState = initialState,
            });
        await Assert.That(started.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);

        var stampedeTasks = Enumerable.Range(0, 32)
            .Select(_ => runtime.ObserveWorkflowStateAsync("tenant-q", workflow.Name, workflow.Version, scope).AsTask())
            .ToArray();
        var stampedeResults = await Task.WhenAll(stampedeTasks);
        var firstObserved = stampedeResults[0];
        await Assert.That(firstObserved).IsNotNull();
        for (int i = 1; i < stampedeResults.Length; i++)
        {
            await Assert.That(stampedeResults[i]).IsSameReferenceAs(firstObserved);
        }

        var paused = await runtime.PauseWorkflowAsync("tenant-q", workflow.Name, workflow.Version, scope);
        await Assert.That(paused.Status).IsEqualTo(ServerWorkflowRunStatus.Paused);

        var observedAfterPause = await runtime.ObserveWorkflowStateAsync("tenant-q", workflow.Name, workflow.Version, scope);
        await Assert.That(observedAfterPause).IsNotNull();
        await Assert.That(observedAfterPause!.Status).IsEqualTo(ServerWorkflowRunStatus.Paused);
        await Assert.That(observedAfterPause.Generation).IsEqualTo(paused.Generation);

        var resumed = await runtime.ResumeWorkflowAsync("tenant-q", workflow.Name, workflow.Version, scope);
        await Assert.That(resumed.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);

        var observedAfterResume = await runtime.ObserveWorkflowStateAsync("tenant-q", workflow.Name, workflow.Version, scope);
        await Assert.That(observedAfterResume).IsNotNull();
        await Assert.That(observedAfterResume!.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);

        var signaled = await runtime.SignalWorkflowAsync(
            "tenant-q",
            workflow.Name,
            workflow.Version,
            scope,
            new ServerWorkflowSignalRequest
            {
                SignalName = "confirmed",
                DeduplicationId = "sig-dedup-1",
                Payload = MakeOrderPayload("tenant-q", count: 7),
            });
        var observedAfterSignal = await runtime.ObserveWorkflowStateAsync("tenant-q", workflow.Name, workflow.Version, scope);
        await Assert.That(observedAfterSignal).IsNotNull();
        await Assert.That(observedAfterSignal!.Status).IsEqualTo(signaled.Status);
        await Assert.That(observedAfterSignal.Generation).IsEqualTo(signaled.Generation);

        var fusionCache = sp.GetRequiredService<IFusionCache>();
        string queryKey = ServerWorkflowRuntime.FormatObservedQueryKey("tenant-q", workflow.Name, workflow.Version, scope);
        await fusionCache.SetAsync(queryKey, "synthetic-poison-entry");

        var internalRead = await runtime.QueryWorkflowStateAsync("tenant-q", workflow.Name, workflow.Version, scope);
        await Assert.That(internalRead).IsNotNull();
        await Assert.That(internalRead!.Status).IsEqualTo(signaled.Status);
        await Assert.That(internalRead.Generation).IsEqualTo(signaled.Generation);
    }

    [Test]
    [RedisCacheRequired]
    public async Task MultiReplicaResp_PropagatesPostCommitQueryInvalidationAndProgramSharingAcrossReplicas()
    {
        string redisConn = Environment.GetEnvironmentVariable("BIFROST_REDIS_TEST_CONN")!;
        string serviceName = "srvcache" + Guid.NewGuid().ToString("N")[..10];
        await using var db = await BifrostServerTests.PrivateDatabase.CreateAsync(RequirePostgresConnection());

        await using var replica1 = BuildRespServerProvider(db.ConnectionString, redisConn, serviceName);
        await using var replica2 = BuildRespServerProvider(db.ConnectionString, redisConn, serviceName);

        var runtime1 = replica1.GetRequiredService<ServerWorkflowRuntime>();
        var runtime2 = replica2.GetRequiredService<ServerWorkflowRuntime>();
        await runtime1.InitializeAsync();
        await runtime2.InitializeAsync();

        var program = PortableDeclarationFixtures.Load().Single(static f => f.Name == "signal-reducer/valid");
        var compiled = ProgramRegistry.CompileProgram(program.Canonical)!;
        var workflow = compiled.Graph.Workflows.Single(static w => w.Key.Name == "parent").Key;
        var principal = new RemoteJobPrincipal { TenantId = "tenant-resp", ActorId = "publisher-resp" };
        var publisher1 = new ProgramRegistry(
            replica1.GetRequiredService<Npgsql.NpgsqlDataSource>(),
            AllowAllPrograms,
            artifactCache: replica1.GetRequiredService<ProgramRegistry>().ArtifactCache);
        var planner2 = replica2.GetRequiredService<ServerProgramPlanner>();

        var pub = await publisher1.PublishAsync(principal, program.Canonical, proved: null, CancellationToken.None);
        await Assert.That(pub).IsTypeOf<ProgramPublishOutcome.Published>();
        var act = await publisher1.ActivateAsync(
            principal,
            ProgramActivation.For(new ProgramService(string.Empty, "resp-svc"), compiled, "act-resp-1", expectedDigest: null),
            CancellationToken.None);
        await Assert.That(act).IsTypeOf<ProgramActivationOutcome.Activated>();

        var resolvedOnReplica2 = await planner2.Resolver.ResolvePinnedAsync("tenant-resp", "act-resp-1", program.Digest, CancellationToken.None);
        await Assert.That(resolvedOnReplica2).IsNotNull();
        await Assert.That(planner2.Resolver.CatalogReads).IsEqualTo(0L);

        string scope = "resp-scope-" + Guid.NewGuid().ToString("N")[..8];
        var started = await runtime1.StartWorkflowAsync(
            "tenant-resp",
            new ServerWorkflowStartRequest
            {
                WorkflowName = workflow.Name,
                WorkflowVersion = workflow.Version,
                Scope = scope,
                OperationKey = "op-" + scope,
                InitialState = MakeOrderStateEnvelope("tenant-resp", count: 1),
            });
        await Assert.That(started.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);

        var warmReplica2 = await runtime2.ObserveWorkflowStateAsync("tenant-resp", workflow.Name, workflow.Version, scope);
        await Assert.That(warmReplica2).IsNotNull();
        await Assert.That(warmReplica2!.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);

        await runtime1.PauseWorkflowAsync("tenant-resp", workflow.Name, workflow.Version, scope);

        var converged = await WaitForConditionAsync(async () =>
        {
            var observed = await runtime2.ObserveWorkflowStateAsync("tenant-resp", workflow.Name, workflow.Version, scope);
            return observed is { Status: ServerWorkflowRunStatus.Paused };
        });
        await Assert.That(converged).IsTrue();
    }

    [Test]
    public async Task ClassD1_EpochFencing_RejectsStaleOwnerAndPointerFillsAfterActivation()
    {
        var sharedL2 = new InMemoryBufferDistributedCache();
        var backplaneHub = new InProcessBackplaneHub();
        await using var replica1CacheSp = BuildReplicaCacheProvider(sharedL2, backplaneHub);
        await using var replica2CacheSp = BuildReplicaCacheProvider(sharedL2, backplaneHub);

        var cache1 = new HybridProgramArtifactCache(replica1CacheSp.GetRequiredService<HybridCache>());
        var cache2 = new HybridProgramArtifactCache(replica2CacheSp.GetRequiredService<HybridCache>());
        var service = new ProgramService(string.Empty, "orders");

        await cache1.InvalidateActivationPointersAsync("tenant-epoch", service, new[] { "parent" }, epoch: 2, CancellationToken.None);

        await cache2.SetWorkflowOwnerAsync("tenant-epoch", "parent", owner: null, epoch: 1, CancellationToken.None);
        await cache2.SetServicePointerAsync("tenant-epoch", service, new CachedServicePointer("stale-digest", "act-1", Retired: false, Epoch: 1), CancellationToken.None);

        var (ownerFound, _, _) = await cache2.TryGetWorkflowOwnerAsync("tenant-epoch", "parent", CancellationToken.None);
        var pointer = await cache2.TryGetServicePointerAsync("tenant-epoch", service, CancellationToken.None);
        await Assert.That(ownerFound).IsFalse();
        await Assert.That(pointer).IsNull();

        await cache2.SetWorkflowOwnerAsync("tenant-epoch", "parent", service, epoch: 2, CancellationToken.None);
        await cache2.SetServicePointerAsync("tenant-epoch", service, new CachedServicePointer("fresh-digest", "act-2", Retired: false, Epoch: 2), CancellationToken.None);

        var (freshOwnerFound, freshOwner, _) = await cache2.TryGetWorkflowOwnerAsync("tenant-epoch", "parent", CancellationToken.None);
        var freshPointer = await cache2.TryGetServicePointerAsync("tenant-epoch", service, CancellationToken.None);
        await Assert.That(freshOwnerFound).IsTrue();
        await Assert.That(freshOwner).IsEqualTo(service);
        await Assert.That(freshPointer?.Digest).IsEqualTo("fresh-digest");
    }

    [Test]
    public async Task PostCommitEviction_LogsAndDoesNotFailCommittedWorkWhenCacheThrows()
    {
        await using var db = await BifrostServerTests.PrivateDatabase.CreateAsync(RequirePostgresConnection());
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<HybridCache>(new ThrowingRemoveHybridCache());
        services.AddBifrostServer(db.ConnectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultHandlerBaseUri = new Uri("http://127.0.0.1:9");
            opts.DefaultPoolCapacity = 8;
            opts.EnableBackgroundRecovery = false;
        });

        await using var sp = services.BuildServiceProvider();
        var runtime = sp.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        var deployments = sp.GetRequiredService<ServerDeploymentRegistry>();
        var dataSource = sp.GetRequiredService<Npgsql.NpgsqlDataSource>();

        await InsertSeedDeploymentRowAsync(dataSource, "tenant-throw", "dep-throw-1");
        var drained = await deployments.MarkDrainingAsync("tenant-throw", "dep-throw-1", CancellationToken.None);
        await Assert.That(drained).IsNotNull();
        await Assert.That(drained!.Draining).IsTrue();

        var program = PortableDeclarationFixtures.Load().Single(static f => f.Name == "signal-reducer/valid");
        var compiled = ProgramRegistry.CompileProgram(program.Canonical)!;
        var workflow = compiled.Graph.Workflows.Single(static w => w.Key.Name == "parent").Key;
        var principal = new RemoteJobPrincipal { TenantId = "tenant-throw", ActorId = "publisher-throw" };
        var publisher = new ProgramRegistry(dataSource, AllowAllPrograms, artifactCache: sp.GetRequiredService<ProgramRegistry>().ArtifactCache);
        var pub = await publisher.PublishAsync(principal, program.Canonical, proved: null, CancellationToken.None);
        await Assert.That(pub).IsTypeOf<ProgramPublishOutcome.Published>();
        var act = await publisher.ActivateAsync(
            principal,
            ProgramActivation.For(new ProgramService(string.Empty, "throw-svc"), compiled, "act-throw-1", expectedDigest: null),
            CancellationToken.None);
        await Assert.That(act).IsTypeOf<ProgramActivationOutcome.Activated>();

        var started = await runtime.StartWorkflowAsync(
            "tenant-throw",
            new ServerWorkflowStartRequest
            {
                WorkflowName = workflow.Name,
                WorkflowVersion = workflow.Version,
                Scope = "scope-throw-1",
                OperationKey = "op-throw-1",
                InitialState = MakeOrderStateEnvelope("tenant-throw", count: 0),
            });
        await Assert.That(started.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);

        var paused = await runtime.PauseWorkflowAsync("tenant-throw", workflow.Name, workflow.Version, "scope-throw-1");
        await Assert.That(paused.Status).IsEqualTo(ServerWorkflowRunStatus.Paused);
    }

    [Test]
    public async Task BindStartContent_UsesCanonicalDefaultEscapedDigest()
    {
        var request = new ServerWorkflowStartRequest
        {
            WorkflowName = "orders",
            WorkflowVersion = 1,
            Scope = "order-é+café",
            OperationKey = "op-key-1",
            InitialState = MakeOrderStateEnvelope("tenant-é", count: 3),
        };

        var canonicalOptions = new JsonSerializerOptions(ServerWireJson.Options)
        {
            Encoder = System.Text.Encodings.Web.JavaScriptEncoder.Default,
        };
        string canonicalJson = JsonSerializer.Serialize(request with { OperationKey = null }, canonicalOptions);
        string expectedKey = "op-key-1" + ServerWorkflowRuntime.StartContentMark + Bifrost.Buffers.Utf8Sha256.HexLower(canonicalJson);

        var bound = ServerWorkflowRuntime.BindStartContent(request);
        await Assert.That(bound.OperationKey).IsEqualTo(expectedKey);
    }

    private static string RequirePostgresConnection() =>
        Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is { Length: > 0 } allocConn
            ? allocConn
            : Environment.GetEnvironmentVariable("BIFROST_POSTGRES_TEST_CONN") is { Length: > 0 } pgConn
                ? pgConn
                : throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");

    private static StateEnvelopeV1 MakeOrderStateEnvelope(string tenant, int count)
    {
        var payload = MakeOrderPayload(tenant, count);
        return new()
        {
            SchemaId = "order.v1",
            SchemaVersion = 1,
            Digest = ServerStepStore.ComputePrefixedSha256(payload),
            MaxInlineBytes = 65_536,
            Payload = payload,
        };
    }

    private static JsonElement MakeOrderPayload(string tenant, int count) =>
        JsonSerializer.SerializeToElement(
            new { total = "10", count, tenant, customer = "cust-1" },
            WireOptions);

    private static byte[] BuildCanonicalOrderAdapter()
    {
        string text = "{\"source\":{\"id\":\"route.v1\",\"digest\":" + JsonSerializer.Serialize(RouteSchemaDigest)
            + "},\"target\":{\"id\":\"order.v1\",\"digest\":" + JsonSerializer.Serialize(OrderSchemaDigest)
            + "},\"expression\":{\"kind\":\"object\",\"members\":{\"total\":{\"kind\":\"literal\",\"value\":{\"type\":\"decimal\",\"value\":\"0\"}},"
            + "\"count\":{\"kind\":\"literal\",\"value\":{\"type\":\"integer\",\"value\":0}},\"tenant\":{\"kind\":\"field\",\"input\":\"payload\",\"path\":[\"tenant\"]},"
            + "\"customer\":{\"kind\":\"field\",\"input\":\"payload\",\"path\":[\"customer\"]}}}}";
        return CanonicalGraphJson.TryCanonicalize(Encoding.UTF8.GetBytes(text), out byte[] canonical, out _)
            ? canonical
            : throw new InvalidOperationException("Adapter document is not valid JSON.");
    }

    private static async Task InsertSeedDeploymentRowAsync(Npgsql.NpgsqlDataSource dataSource, string tenant, string deploymentId)
    {
        await using var cmd = dataSource.CreateCommand(
            """
            INSERT INTO bifrost_server.deployment (
                tenant, deployment_id, deployment_name, base_uri, protocol_version,
                graph_digest, manifest, state_schema_versions, draining, registered_at
            )
            VALUES ($1, $2, 'seed-deploy', 'http://127.0.0.1:9', '1.0', 'digest-seed', '{}'::jsonb, '{}'::jsonb, false, clock_timestamp())
            """);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(deploymentId);
        await cmd.ExecuteNonQueryAsync();
    }

    private static ServiceProvider BuildReplicaServerProvider(
        string pgConnectionString,
        InMemoryBufferDistributedCache sharedL2,
        InProcessBackplaneHub hub)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IDistributedCache>(sharedL2);
        services.AddSingleton<IFusionCacheBackplane>(hub.CreateNode());
        services.AddBifrostFusionCache(options =>
        {
            options.JitterMaxDuration = TimeSpan.Zero;
            options.AllowBackgroundDistributedCacheOperations = false;
            options.AllowBackgroundBackplaneOperations = false;
        });
        services.AddBifrostServer(pgConnectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultHandlerBaseUri = new Uri("http://127.0.0.1:9");
            opts.DefaultPoolCapacity = 8;
            opts.EnableBackgroundRecovery = false;
        });
        return services.BuildServiceProvider();
    }

    private static ServiceProvider BuildRespServerProvider(string pgConnectionString, string redisConn, string serviceName)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddBifrostFusionCache(options =>
        {
            options.RedisConnectionString = redisConn;
            options.ServiceName = serviceName;
            options.RedisInstanceName = serviceName + ":";
            options.JitterMaxDuration = TimeSpan.Zero;
            options.AllowBackgroundDistributedCacheOperations = false;
            options.AllowBackgroundBackplaneOperations = false;
        });
        services.AddBifrostServer(pgConnectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultHandlerBaseUri = new Uri("http://127.0.0.1:9");
            opts.DefaultPoolCapacity = 8;
            opts.EnableBackgroundRecovery = false;
        });
        return services.BuildServiceProvider();
    }

    private static ServiceProvider BuildReplicaCacheProvider(
        InMemoryBufferDistributedCache sharedL2,
        InProcessBackplaneHub hub)
    {
        var services = new ServiceCollection();
        services.AddSingleton<IDistributedCache>(sharedL2);
        services.AddSingleton<IFusionCacheBackplane>(hub.CreateNode());
        services.AddBifrostFusionCache(options =>
        {
            options.JitterMaxDuration = TimeSpan.Zero;
            options.AllowBackgroundDistributedCacheOperations = false;
            options.AllowBackgroundBackplaneOperations = false;
        });
        return services.BuildServiceProvider();
    }

    private static async Task<bool> WaitForConditionAsync(Func<Task<bool>> predicate)
    {
        var deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(5);
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (await predicate())
            {
                return true;
            }

            await Task.Yield();
        }

        return await predicate();
    }

    [AttributeUsage(AttributeTargets.Method)]
    internal sealed class RedisCacheRequiredAttribute()
        : SkipAttribute("Set BIFROST_REDIS_TEST_CONN to run multi-replica RESP integration tests.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("BIFROST_REDIS_TEST_CONN")));
    }

    private sealed class InMemoryBufferDistributedCache : IBufferDistributedCache
    {
        private readonly ConcurrentDictionary<string, byte[]> entries = new(StringComparer.Ordinal);

        public byte[] GetRawWire(string keyFragment) =>
            this.entries.First(kv => kv.Key.Contains(keyFragment, StringComparison.Ordinal)).Value;

        public bool TryGet(string key, IBufferWriter<byte> destination)
        {
            if (!this.entries.TryGetValue(key, out byte[]? value))
            {
                return false;
            }

            destination.Write(value);
            return true;
        }

        public ValueTask<bool> TryGetAsync(string key, IBufferWriter<byte> destination, CancellationToken token = default) =>
            ValueTask.FromResult(this.TryGet(key, destination));

        public void Set(string key, ReadOnlySequence<byte> value, DistributedCacheEntryOptions options) =>
            this.entries[key] = value.ToArray();

        public ValueTask SetAsync(string key, ReadOnlySequence<byte> value, DistributedCacheEntryOptions options, CancellationToken token = default)
        {
            this.Set(key, value, options);
            return ValueTask.CompletedTask;
        }

        public byte[]? Get(string key) => this.entries.TryGetValue(key, out byte[]? value) ? value : null;

        public Task<byte[]?> GetAsync(string key, CancellationToken token = default) => Task.FromResult(this.Get(key));

        public void Refresh(string key)
        {
        }

        public Task RefreshAsync(string key, CancellationToken token = default) => Task.CompletedTask;

        public void Remove(string key) => this.entries.TryRemove(key, out _);

        public Task RemoveAsync(string key, CancellationToken token = default)
        {
            this.Remove(key);
            return Task.CompletedTask;
        }

        public void Set(string key, byte[] value, DistributedCacheEntryOptions options) => this.entries[key] = value;

        public Task SetAsync(string key, byte[] value, DistributedCacheEntryOptions options, CancellationToken token = default)
        {
            this.Set(key, value, options);
            return Task.CompletedTask;
        }
    }

    private sealed class InProcessBackplaneHub
    {
        private readonly ConcurrentBag<Node> nodes = [];

        public IFusionCacheBackplane CreateNode()
        {
            var node = new Node(this);
            this.nodes.Add(node);
            return node;
        }

        private void Broadcast(Node sender, BackplaneMessage message)
        {
            foreach (var peer in this.nodes)
            {
                if (!ReferenceEquals(peer, sender))
                {
                    peer.Deliver(message);
                }
            }
        }

        private sealed class Node(InProcessBackplaneHub hub) : IFusionCacheBackplane
        {
            private Action<BackplaneMessage>? handler;

            public void Subscribe(BackplaneSubscriptionOptions options) => this.handler = options.IncomingMessageHandler;

            public ValueTask SubscribeAsync(BackplaneSubscriptionOptions options)
            {
                this.Subscribe(options);
                return ValueTask.CompletedTask;
            }

            public void Unsubscribe() => this.handler = null;

            public ValueTask UnsubscribeAsync()
            {
                this.Unsubscribe();
                return ValueTask.CompletedTask;
            }

            public void Publish(BackplaneMessage message, FusionCacheEntryOptions options, CancellationToken token = default) =>
                hub.Broadcast(this, message);

            public ValueTask PublishAsync(BackplaneMessage message, FusionCacheEntryOptions options, CancellationToken token = default)
            {
                this.Publish(message, options, token);
                return ValueTask.CompletedTask;
            }

            public void Deliver(BackplaneMessage message) => this.handler?.Invoke(message);
        }
    }

    private sealed class ThrowingRemoveHybridCache : HybridCache
    {
        public override ValueTask<T> GetOrCreateAsync<TState, T>(
            string key,
            TState state,
            Func<TState, CancellationToken, ValueTask<T>> factory,
            HybridCacheEntryOptions? options = null,
            IEnumerable<string>? tags = null,
            CancellationToken cancellationToken = default) =>
            factory(state, cancellationToken);

        public override ValueTask SetAsync<T>(
            string key,
            T value,
            HybridCacheEntryOptions? options = null,
            IEnumerable<string>? tags = null,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromException(new InvalidOperationException($"Simulated cache set failure for '{key}'."));

        public override ValueTask RemoveAsync(string key, CancellationToken cancellationToken = default) =>
            ValueTask.FromException(new InvalidOperationException($"Simulated cache remove failure for '{key}'."));

        public override ValueTask RemoveByTagAsync(string tag, CancellationToken cancellationToken = default) =>
            ValueTask.FromException(new InvalidOperationException($"Simulated cache tag remove failure for '{tag}'."));
    }
}
