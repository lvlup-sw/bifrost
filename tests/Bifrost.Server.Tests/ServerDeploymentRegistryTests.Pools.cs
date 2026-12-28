// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.Pools.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The server serves several pools (DR-12, task 5.5). Each pool has its own dispatcher, lanes, limits and timed
/// waits. A step of a published program runs in the pool that the program states for its job, and a run whose next
/// step is in another pool moves there with one call of <c>hand_off_cross_pool_v1</c>.
/// </summary>
[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class ServerDeploymentRegistryTests
{
    /// <summary>
    /// A pool of capacity one runs one step at a time, while the default pool of the same server runs two at the same
    /// time. The run that finds the small pool full gets a queue row in that pool from its cross-pool call (two hand-offs at the same time can share one call), and a
    /// queued claim of that pool runs it when the place is free (DR-15: 1 exchange and a claim without room). A
    /// signal wait that a run enters after a step in the small pool is a timed wait of that pool, and the sweep of
    /// that pool fires its timeout.
    /// </summary>
    /// <remarks>
    /// Broken controls, run by hand: when the program pool of a job is ignored (all steps in the default pool), two
    /// <c>slow</c> steps run at the same time and the wait is a wait of the default pool. When the timed sweep reads
    /// only the default pool, the timeout of the wait never fires and the run stays at the wait.
    /// </remarks>
    [Test]
    public async Task EachPoolEnforcesItsOwnLimitsAndTimers()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var gate = new PoolGate();
        var counter = new ExchangeCounter();
        await using var worker = await StartSdkWorkerAsync("pool-worker", builder =>
        {
            foreach (string job in new[] { "add", "slow", "slowwide", "tick" })
            {
                builder.AddJobContract(PoolContract(job));
            }

            builder
                .AddRawJobHandler("add", 1, static (_, input, _) => ValueTask.FromResult(Bump(input, 1)), PortableSchema, PortableSchema)
                .AddRawJobHandler("slow", 1, (_, input, ct) => gate.RunAsync("slow", input, ct), PortableSchema, PortableSchema)
                .AddRawJobHandler("slowwide", 1, (_, input, ct) => gate.RunAsync("slowwide", input, ct), PortableSchema, PortableSchema)
                .AddRawJobHandler("tick", 1, (_, input, _) => gate.Pass("tick", input), PortableSchema, PortableSchema);
        });
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter, configure: static opts => opts.AddPool("narrow", 1));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-pool-worker", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PoolProgram(
            ("add", "default"), ("slow", "narrow"), ("slowwide", "default"), ("tick", "narrow")));
        await Assert.That(runtime.ServedPools.ToArray()).IsEquivalentTo(new[] { "default", "narrow" });

        long crossPool = counter.Count("hand_off_cross_pool_v1(");
        long queuedClaims = counter.Count("claim_queued_leases_v2(");
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("narrow-flow", "a", count: 0));
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("narrow-flow", "b", count: 0));
        await gate.WaitForInFlightAsync("slow", 1);
        await WaitForCountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1 AND pool = 'narrow'", 1);
        await Assert.That(gate.Max("slow")).IsEqualTo(1);
        gate.Release("slow");
        foreach (string scope in new[] { "a", "b" })
        {
            using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var settled = await runtime.AttachWorkflowAsync(PortableTenant, "narrow-flow", 1, scope, attach.Token);
            await Assert.That(settled!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(scope);
            await Assert.That(StateCount(settled)).IsEqualTo(1);
        }

        await Assert.That(gate.Max("slow")).IsEqualTo(1);
        await Assert.That(gate.Calls("slow")).IsEqualTo(2);
        await Assert.That(counter.Count("hand_off_cross_pool_v1(") - crossPool).IsBetween(1L, 2L);
        await Assert.That(counter.Count("claim_queued_leases_v2(") - queuedClaims).IsGreaterThanOrEqualTo(1L);

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("wide-flow", "c", count: 0));
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("wide-flow", "d", count: 0));
        await gate.WaitForInFlightAsync("slowwide", 2);
        gate.Release("slowwide");
        foreach (string scope in new[] { "c", "d" })
        {
            using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var settled = await runtime.AttachWorkflowAsync(PortableTenant, "wide-flow", 1, scope, attach.Token);
            await Assert.That(settled!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(scope);
        }

        await Assert.That(gate.Max("slowwide")).IsEqualTo(2);

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("timer-flow", "t", count: 0));
        await WaitForRunAsync(runtime, "timer-flow", "t", static run => run.CurrentNode == "wait" && run.Status == ServerWorkflowRunStatus.Waiting);
        await Assert.That(await ReadTextAsync(
            db.ConnectionString, "SELECT pool FROM bifrost_server.workflow_signal_cursor WHERE tenant = $1 AND scope = 't'", PortableTenant)).IsEqualTo("narrow");
        using (var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30)))
        {
            var timedOut = await runtime.AttachWorkflowAsync(PortableTenant, "timer-flow", 1, "t", attach.Token);
            await Assert.That(timedOut!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(StateCount(timedOut)).IsEqualTo(78);
        }

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("signal-flow", "s", count: 0));
        await WaitForRunAsync(runtime, "signal-flow", "s", static run => run.CurrentNode == "wait" && run.Status == ServerWorkflowRunStatus.Waiting);
        await Assert.That(await ReadTextAsync(
            db.ConnectionString, "SELECT pool FROM bifrost_server.workflow_signal_cursor WHERE tenant = $1 AND scope = 's'", PortableTenant)).IsEqualTo("default");
        await runtime.SignalWorkflowAsync(
            PortableTenant, "signal-flow", 1, "s", new ServerWorkflowSignalRequest { SignalName = "go", DeduplicationId = "go-s", Payload = new { count = 0, tags = Array.Empty<int>() } });
        using (var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30)))
        {
            var signaled = await runtime.AttachWorkflowAsync(PortableTenant, "signal-flow", 1, "s", attach.Token);
            await Assert.That(signaled!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(StateCount(signaled)).IsEqualTo(41);
        }

        await Assert.That(gate.Calls("tick")).IsEqualTo(2);
    }

    /// <summary>
    /// A pool of capacity 128 runs 128 handlers at the same time, for the default pool and for an added pool. Each handler
    /// waits until the test releases it, so the count of handlers that wait together is the concurrency of the pool.
    /// </summary>
    /// <remarks>Broken control, run by hand: with 64 workers for each pool, 64 handlers wait and the test times out.</remarks>
    [Test]
    [Arguments("wide-flow", "slowwide")]
    [Arguments("narrow-flow", "slow")]
    public async Task APoolOfCapacity128Runs128HandlersAtTheSameTime(string workflow, string job)
    {
        const int capacity = 128;
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var gate = new PoolGate();
        await using var worker = await StartSdkWorkerAsync("full-pool-worker", builder =>
        {
            foreach (string held in new[] { "slow", "slowwide" })
            {
                builder.AddJobContract(PoolContract(held)).AddRawJobHandler(held, 1, (_, input, ct) => gate.RunAsync(held, input, ct), PortableSchema, PortableSchema);
            }

            builder.AddJobContract(PoolContract("add")).AddRawJobHandler("add", 1, static (_, input, _) => ValueTask.FromResult(Bump(input, 1)), PortableSchema, PortableSchema);
        });
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null, configure: static opts =>
        {
            opts.DefaultPoolCapacity = capacity;
            opts.AddPool("other", capacity);
        });
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-full-pool", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PoolProgram(("add", "default"), ("slow", "other"), ("slowwide", "default")));

        await Task.WhenAll(Enumerable.Range(0, capacity).Select(index =>
            runtime.StartWorkflowAsync(PortableTenant, PortableStart(workflow, $"full-{index}", count: 0)).AsTask()));
        await gate.WaitForInFlightAsync(job, capacity);
        await Assert.That(gate.Max(job)).IsEqualTo(capacity);
        gate.Release(job);
        await WaitForCountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND status = 'Succeeded'", capacity);
        await Assert.That(gate.Calls(job)).IsEqualTo(capacity);
    }

    /// <summary>
    /// One claimed page of a pool has timeouts whose next steps are in two pools. The server sends one call for each
    /// successor pool, a step with no place waits in the queue of its own pool, and each step runs one time.
    /// </summary>
    [Test]
    public async Task ADuePageWhoseStepsAreInTwoPoolsTakesOneCallForEachPool()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        int calls = 0;
        await using var worker = await StartSdkWorkerAsync("page-worker", builder =>
        {
            foreach (string job in new[] { "add", "tick" })
            {
                builder.AddJobContract(PoolContract(job)).AddRawJobHandler(
                    job,
                    1,
                    (_, input, _) =>
                    {
                        Interlocked.Increment(ref calls);
                        return ValueTask.FromResult(Bump(input, 1));
                    },
                    PortableSchema,
                    PortableSchema);
            }
        });
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null, configure: static opts =>
        {
            opts.AddPool("narrow", 1);
            opts.EnableBackgroundRecovery = false;
        });
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-page-worker", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PoolProgram(("add", "default"), ("tick", "narrow")));
        var runs = Enumerable.Range(0, 8).Select(static index => (Workflow: index % 2 == 0 ? "late-add-flow" : "late-tick-flow", Scope: $"p{index}")).ToArray();
        using var setup = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        await ServerSweepLoop.RunWhileAsync(
            runtime,
            async () =>
            {
                foreach (var (workflow, scope) in runs)
                {
                    await runtime.StartWorkflowAsync(PortableTenant, PortableStart(workflow, scope, count: 0));
                    await WaitForRunAsync(runtime, workflow, scope, static run => run.CurrentNode == "wait" && run.Status == ServerWorkflowRunStatus.Waiting);
                }
            },
            setup.Token);

        await using (var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var connection = connectionScope.Connection;
            await using var due = new NpgsqlCommand(
                """
                WITH due AS (
                    UPDATE bifrost_server.workflow_signal_cursor SET timeout_at = clock_timestamp() - interval '1 second'
                    WHERE tenant = $1 AND status = 'Pending' RETURNING cursor_id)
                UPDATE bifrost_server.workflow_queue AS q SET not_before = clock_timestamp() - interval '1 second'
                FROM due WHERE q.invocation_id = due.cursor_id
                """,
                connection);
            PgParamBuilder.For(due.Parameters).Text(PortableTenant);
            await Assert.That(await due.ExecuteNonQueryAsync()).IsEqualTo(8);
        }

        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        await runtime.DrainDueTimedWaitsAsync(limit.Token);
        await ServerSweepLoop.RunWhileAsync(
            runtime,
            async () =>
            {
                foreach (var (workflow, scope) in runs)
                {
                    var settled = await runtime.AttachWorkflowAsync(PortableTenant, workflow, 1, scope, limit.Token);
                    await Assert.That(settled!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(scope);
                    await Assert.That(StateCount(settled)).IsEqualTo(78);
                }
            },
            limit.Token);

        await Assert.That(await CountAsync(
            db.ConnectionString,
            "SELECT count(DISTINCT resolved_at) FROM bifrost_server.workflow_signal_cursor WHERE tenant = $1 AND status = 'TimedOut'",
            PortableTenant)).IsEqualTo(2L);
        await Assert.That(Volatile.Read(ref calls)).IsEqualTo(16);
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_slot WHERE tenant = $1", PortableTenant)).IsEqualTo(0L);
    }

    /// <summary>
    /// A pool is added once, with a capacity of at least one, and the default pool cannot be added again: the server
    /// refuses such options when it registers.
    /// </summary>
    [Test]
    public async Task APoolIsServedOnceWithItsOwnCapacity()
    {
        var options = new BifrostServerOptions().AddPool("narrow", 1);
        await Assert.That(options.AdditionalPools["narrow"]).IsEqualTo(1);
        await Assert.That(() => options.AddPool("narrow", 2)).Throws<ArgumentException>();
        await Assert.That(() => options.AddPool("other", 0)).Throws<ArgumentOutOfRangeException>();
        var services = new ServiceCollection();
        await Assert.That(() => services.AddBifrostServer("Host=127.0.0.1;Database=unused", static opts => opts.AddPool("default", 2)))
            .Throws<ArgumentException>();
    }

    /// <summary>
    /// A C# step in the default pool hands its run to a TypeScript step in another pool. The hand-off is one call of
    /// <c>hand_off_cross_pool_v1</c>, and with room in the target pool the next step gets its lease in that commit,
    /// so no queued claim runs (DR-15: a cross-pool step is 1 exchange with room). The TypeScript worker runs on Node
    /// against this server: without Node the test fails. The test drives the two background recovery probes
    /// separately and counts both outside the handoff window.
    /// </summary>
    /// <remarks>
    /// Broken control, run by hand: when the server ignores the program pool of a job, the run takes a same-pool
    /// hand-off and the count of cross-pool calls is zero.
    /// </remarks>
    [Test]
    [CountGate("cross-pool-step", CountHost.Server)]
    public async Task ACSharpStepHandsOffToATypeScriptStepInAnotherPool()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var counter = new ExchangeCounter();
        await using var worker = await StartSdkWorkerAsync("relay-worker", builder => builder
            .AddJobContract(PoolContract("add"))
            .AddRawJobHandler("add", 1, static (_, input, _) => ValueTask.FromResult(Bump(input, 1)), PortableSchema, PortableSchema));
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter, configure: static opts =>
        {
            opts.AddPool("ts", 2);
            opts.EnableBackgroundRecovery = false;
        });
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await using var shipper = await NodeProcess.StartWorkerAsync(new
        {
            Behaviour = "bump",
            ServerUrl = server.BaseUri.ToString(),
            Sessions = true,
            Contract = PoolContract("ship"),
        });
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-relay-csharp", BaseUri = worker.BaseUri });
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-relay-ts", BaseUri = shipper.Url });
        await PublishAndActivateAsync(server.BaseUri, PoolProgram(("add", "default"), ("ship", "ts")));

        foreach (string scope in new[] { "warm-up", "counted" })
        {
            long crossPool = counter.Count("hand_off_cross_pool_v1(");
            long queuedClaims = counter.Count("claim_queued_leases_v2(");
            long sameExchange = counter.Count("hand_off_v2(");
            int attempts = shipper.Count("attempt");
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart("relay-flow", scope, count: 0));
            using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var finished = await runtime.AttachWorkflowAsync(PortableTenant, "relay-flow", 1, scope, attach.Token);
            await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
            await Assert.That(StateCount(finished)).IsEqualTo(101).Because(scope);
            await shipper.WaitForAsync(e => Event(e) == "attempt" && shipper.Count("attempt") > attempts);
            await Assert.That(shipper.Count("attempt") - attempts).IsEqualTo(1).Because(scope);
            await Assert.That(counter.Count("hand_off_cross_pool_v1(") - crossPool).IsEqualTo(1L).Because(scope);
            await Assert.That(counter.Count("hand_off_v2(") - sameExchange).IsEqualTo(0L).Because(scope);
            if (scope == "counted")
            {
                await Assert.That(counter.Count("claim_queued_leases_v2(") - queuedClaims).IsEqualTo(0L);
            }
        }

        long beforeRecovery = counter.Count("claim_queued_leases_v2(");
        await runtime.RecoverInFlightWorkflowsAsync(CancellationToken.None);
        await Assert.That(counter.Count("claim_queued_leases_v2(") - beforeRecovery).IsEqualTo(2L);
    }

    /// <summary>
    /// A server that serves a second pool keeps the counts of a run in its default pool (DR-15): a portable run of
    /// three steps is four lane calls, reads no snapshot, and makes no cross-pool call. The program states a pool that
    /// the server does not serve, so its steps run in the default pool.
    /// </summary>
    [Test]
    public async Task ASecondPoolDoesNotChangeTheCountsOfTheDefaultPool()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var counter = new ExchangeCounter();
        await using var worker = await StartSdkWorkerAsync("single-pool-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, static (_, input, _) => ValueTask.FromResult(Bump(input, 1)), PortableSchema, PortableSchema));
        await using var server = await StartPortableHostAsync(
            db.ConnectionString,
            counter,
            configure: static opts =>
            {
                opts.EnableBackgroundRecovery = false;
                opts.AddPool("side", 4);
            });
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-single-pool", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(ChainFlow()));
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "warm-up", count: 0));
        using (var warm = new CancellationTokenSource(TimeSpan.FromSeconds(30)))
        {
            await runtime.AttachWorkflowAsync(PortableTenant, "chain-flow", 1, "warm-up", warm.Token);
        }

        long mark = counter.Exchanges;
        long lanes = PortableLaneCalls(counter);
        long snapshots = counter.Count("read_workflow_snapshots_v1(");
        long crossPool = counter.Count("hand_off_cross_pool_v1(");
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "counted", count: 0));
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(PortableTenant, "chain-flow", 1, "counted", attach.Token);
        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(StateCount(finished)).IsEqualTo(3);
        string log = string.Join('\n', counter.Log.Skip((int)mark).Select(static line => line.Length <= 110 ? line : line[..110]));
        await Assert.That(PortableLaneCalls(counter) - lanes).IsEqualTo(4L).Because(log);
        await Assert.That(counter.Count("read_workflow_snapshots_v1(") - snapshots).IsEqualTo(0L).Because(log);
        await Assert.That(counter.Count("hand_off_cross_pool_v1(") - crossPool).IsEqualTo(0L).Because(log);
    }

    private static JsonElement Bump(JsonElement input, int by) =>
        JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt32() + by, tags = Array.Empty<int>() });

    private static HandlerJobContractV1 PoolContract(string job) => new()
    {
        JobName = job,
        JobVersion = 1,
        RequestSchemaId = PortableSchema,
        RequestSchemaDigest = PortableShapeDigest,
        ResultSchemaId = PortableSchema,
        ResultSchemaDigest = PortableShapeDigest,
    };

    private static async Task WaitForCountAsync(string connectionString, string sql, long expected)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        while (await CountAsync(connectionString, sql, PortableTenant) != expected)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(20), timeout.Token);
        }
    }

    private static async Task<string?> ReadTextAsync(string connectionString, string sql, string tenant)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var read = new NpgsqlCommand(sql, connection);
        PgParamBuilder.For(read.Parameters).Text(tenant);
        return await read.ExecuteScalarAsync() as string;
    }

    /// <summary>
    /// Compiles a format 4 program over <c>acct.v1</c> whose jobs run in the given pools. Its workflows:
    /// <c>narrow-flow</c> (add, then slow), <c>wide-flow</c> (add, then slowwide), <c>timer-flow</c> (tick, then a
    /// signal wait with a timeout of one second, then add), <c>late-add-flow</c> and <c>late-tick-flow</c> (add, then a
    /// signal wait with a timeout of one hour, then add or tick) and <c>relay-flow</c> (add, then ship). A workflow is in the program
    /// only when the program has its jobs.
    /// </summary>
    private static CompiledService PoolProgram(params (string Job, string Pool)[] jobs) => PoolProgram([], jobs);

    /// <summary>The program of <see cref="PoolProgram((string Job, string Pool)[])"/> with more workflows.</summary>
    private static CompiledService PoolProgram(string[] more, params (string Job, string Pool)[] jobs)
    {
        string pools = string.Join(',', jobs.Select(static job => job.Pool).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).Select(static pool =>
            $$"""{"key":"{{pool}}","ordering":"FirstInFirstOut","capacity":8,"perTenantConcurrency":8,"minimumCapacity":1,"maximumCapacity":8}"""));
        string jobDefinitions = string.Join(',', jobs.Select(static job =>
            $$"""{"key":{"name":"{{job.Job}}","version":1},"pool":"{{job.Pool}}","inputSchema":"{{PortableSchema}}","resultSchema":"{{PortableSchema}}","recovery":"Idempotent","receiptRetention":"PT86400S","handler":"accounts.{{job.Job}}"}"""));
        var names = jobs.Select(static job => job.Job).ToHashSet(StringComparer.Ordinal);
        var workflows = new List<string>(more);
        if (names.Contains("add") && names.Contains("slow"))
        {
            workflows.Add(TwoStepFlow("narrow-flow", "add", "slow"));
        }

        if (names.Contains("add") && names.Contains("slowwide"))
        {
            workflows.Add(TwoStepFlow("wide-flow", "add", "slowwide"));
        }

        if (names.Contains("add") && names.Contains("ship"))
        {
            workflows.Add(TwoStepFlow("relay-flow", "add", "ship"));
        }

        if (names.Contains("tick"))
        {
            workflows.Add(TimedOutFlow("timer-flow", "tick", "PT1S", "add"));
            workflows.Add(TimedOutFlow("late-add-flow", "add", "PT3600S", "add"));
            workflows.Add(TimedOutFlow("late-tick-flow", "add", "PT3600S", "tick"));
            workflows.Add(
                $$$$"""
                {"key":{"name":"signal-flow","version":1},"stateSchema":"{{{{PortableSchema}}}}","entry":"one","steps":[
                 {{{{JobDispatch("one", "add", "wait")}}}},
                 {"kind":"Signal","key":"wait","timeout":"PT3600S","signal":{"signalName":"go","payloadSchema":"{{{{PortableSchema}}}}"},"routes":[
                   {"kind":"TimedOut","label":"timed-out","target":"finish","expression":{{{{Field()}}}}},
                   {"kind":"Signaled","label":"signaled","target":"two","expression":{{{{SetCount(Add(Field("count"), Integer(40)))}}}}}]},
                 {{{{JobDispatch("two", "tick", "finish")}}}},
                 {"kind":"End","key":"finish"}]}
                """);
        }

        string json = $$$$"""
            {"formatVersion":4,"serviceKey":"accounts",
             "schemas":[{"id":"{{{{PortableSchema}}}}","digest":"{{{{PortableShapeDigest}}}}","shape":{{{{PortableShape}}}}}],
             "pools":[{{{{pools}}}}],
             "jobs":[{{{{jobDefinitions}}}}],
             "workflows":[{{{{string.Join(',', workflows)}}}}],
             "schedules":[],"requiredCapabilities":[],"roleContracts":[],"imports":[]}
            """;
        var compilation = ServiceCompiler.CompileJson(json);
        return compilation.IsSuccess && compilation.Service is { } service
            ? service
            : throw new InvalidOperationException("The pool program did not compile: " + string.Join("; ", compilation.Diagnostics.Select(static d => $"{d.Code} {d.Path} {d.Message}")));
    }

    private static string TwoStepFlow(string name, string first, string second) =>
        $$$$"""
        {"key":{"name":"{{{{name}}}}","version":1},"stateSchema":"{{{{PortableSchema}}}}","entry":"one","steps":[
         {{{{JobDispatch("one", first, "two")}}}},
         {{{{JobDispatch("two", second, "finish")}}}},
         {"kind":"End","key":"finish"}]}
        """;

    private static string TimedOutFlow(string name, string first, string timeout, string after) =>
        $$$$"""
        {"key":{"name":"{{{{name}}}}","version":1},"stateSchema":"{{{{PortableSchema}}}}","entry":"one","steps":[
         {{{{JobDispatch("one", first, "wait")}}}},
         {"kind":"Signal","key":"wait","timeout":"{{{{timeout}}}}","signal":{"signalName":"go","payloadSchema":"{{{{PortableSchema}}}}"},"routes":[
           {"kind":"TimedOut","label":"timed-out","target":"back","expression":{{{{SetCount(Integer(77))}}}}},
           {"kind":"Signaled","label":"signaled","target":"finish","expression":{{{{Field()}}}}}]},
         {{{{JobDispatch("back", after, "finish")}}}},
         {"kind":"End","key":"finish"}]}
        """;

    private static string JobDispatch(string key, string job, string success) =>
        $$$$"""
        {"kind":"Dispatch","key":"{{{{key}}}}","dispatch":{"job":{"name":"{{{{job}}}}","version":1},"request":{{{{Field()}}}},
         "operation":{"kind":"text","parts":[{"kind":"literal","value":{"type":"string","value":"{{{{key}}}}-"}},{"kind":"unary","op":"integer-to-string","operand":{{{{Field("count")}}}}}]},
         "deadline":{"kind":"literal","value":{"type":"instant","value":"9000-01-01T00:00:00.000Z"}}},
         "routes":[{"kind":"Success","label":"success","target":"{{{{success}}}}","expression":{{{{Result()}}}}},
                   {"kind":"Failure","label":"failure","target":"finish","expression":{{{{SetCount(Integer(0))}}}}},
                   {"kind":"Cancelled","label":"cancelled","target":"finish","expression":{{{{Field()}}}}},
                   {"kind":"Superseded","label":"superseded","target":"finish","expression":{{{{Field()}}}}},
                   {"kind":"ReviewRequired","label":"review","expression":{{{{Field()}}}}}]}
        """;

    /// <summary>Holds the calls of a job until the test releases them, and records how many ran at the same time.</summary>
    private sealed class PoolGate
    {
        private readonly ConcurrentDictionary<string, TaskCompletionSource> releases = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, int[]> counts = new(StringComparer.Ordinal);

        public int Max(string job) => Volatile.Read(ref this.Counts(job)[1]);

        public int Calls(string job) => Volatile.Read(ref this.Counts(job)[2]);

        public void Release(string job) => this.Gate(job).TrySetResult();

        public ValueTask<JsonElement> Pass(string job, JsonElement input)
        {
            Interlocked.Increment(ref this.Counts(job)[2]);
            return ValueTask.FromResult(input);
        }

        public async ValueTask<JsonElement> RunAsync(string job, JsonElement input, CancellationToken cancellationToken)
        {
            int[] counts = this.Counts(job);
            Interlocked.Increment(ref counts[2]);
            int now = Interlocked.Increment(ref counts[0]);
            int seen = Volatile.Read(ref counts[1]);
            while (seen < now)
            {
                int prior = Interlocked.CompareExchange(ref counts[1], now, seen);
                if (prior == seen)
                {
                    break;
                }

                seen = prior;
            }

            try
            {
                await this.Gate(job).Task.WaitAsync(cancellationToken);
                return input;
            }
            finally
            {
                Interlocked.Decrement(ref counts[0]);
            }
        }

        public async Task WaitForInFlightAsync(string job, int expected)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            while (Volatile.Read(ref this.Counts(job)[0]) < expected)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(10), timeout.Token);
            }
        }

        private int[] Counts(string job) => this.counts.GetOrAdd(job, static _ => new int[3]);

        private TaskCompletionSource Gate(string job) =>
            this.releases.GetOrAdd(job, static _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
    }
}
