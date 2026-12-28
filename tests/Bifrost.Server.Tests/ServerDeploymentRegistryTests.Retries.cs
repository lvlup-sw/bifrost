// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.Retries.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Bifrost.Server.Sdk;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The retry policy that a published program states for a dispatch decides how many attempts the server makes and how
/// long it waits between them. A program with no policy keeps the default of the server.
/// </summary>
public sealed partial class ServerDeploymentRegistryTests
{
    /// <summary>
    /// A handler that always fails gets exactly the attempts of the policy, numbered from one, and then the run ends
    /// by the failure route. With no policy the server makes four attempts, as before.
    /// </summary>
    [Test]
    [Arguments(null, 4)]
    [Arguments("""{"maxAttempts":1,"delay":"PT0S"}""", 1)]
    [Arguments("""{"maxAttempts":3,"delay":"PT0S"}""", 3)]
    [Arguments("""{"maxAttempts":6,"delay":"PT0S"}""", 6)]
    [Arguments("""{"maxAttempts":3,"delay":"PT0.05S"}""", 3)]
    public async Task TheRetryPolicyOfTheProgramSetsTheNumberOfAttempts(string? policy, int expected)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var attempts = new ConcurrentQueue<int>();
        await using var worker = await StartRetryWorkerAsync((context, _) =>
        {
            attempts.Enqueue(context.Attempt);
            throw new InvalidOperationException("The job always fails.");
        });
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, RetryFlow(policy));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("retry-flow", "always-fails", count: 5));
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(PortableTenant, "retry-flow", 1, "always-fails", attach.Token);

        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(0).Because("The failure route sets the count to zero.");
        await Assert.That(attempts.ToArray()).IsEquivalentTo(Enumerable.Range(1, expected));
    }

    /// <summary>
    /// A delay that is longer than the lease holds no place and no lease: the run waits in the queue of its pool, the one
    /// place of the pool runs other work, and the retry starts after the delay with the next attempt number and the
    /// recorded sub-steps of the first attempt.
    /// </summary>
    [Test]
    public async Task ALongRetryDelayGivesThePlaceAndTheLeaseBack()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(int Attempt, long At)>();
        int substeps = 0;
        await using var worker = await StartRetryWorkerAsync(async (context, ct) =>
        {
            await context.RunAsync("once", _ => ValueTask.FromResult(Interlocked.Increment(ref substeps)), cancellationToken: ct);
            calls.Enqueue((context.Attempt, Stopwatch.GetTimestamp()));
            if (context.Attempt == 1)
            {
                throw new InvalidOperationException("The first attempt fails.");
            }
        });
        await using var server = await StartRetryHostAsync(
            db.ConnectionString,
            worker,
            string.Join(',', RetryFlow("""{"maxAttempts":2,"delay":"PT4S"}"""), ChainFlow()),
            static opts =>
            {
                opts.DefaultPoolCapacity = 1;
                opts.StepLeaseDuration = TimeSpan.FromSeconds(2);
            });
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("retry-flow", "delayed", count: 5));
        await WaitForCountAsync(db.ConnectionString, ParkedRetries, 1);
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_slot WHERE tenant = $1", PortableTenant)).IsEqualTo(0L);

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "other", count: 0));
        using (var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30)))
        {
            var other = await runtime.AttachWorkflowAsync(PortableTenant, "chain-flow", 1, "other", attach.Token);
            await Assert.That(other!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        }

        await Assert.That(await CountAsync(db.ConnectionString, ParkedRetries, PortableTenant)).IsEqualTo(1L);
        await Assert.That(calls.Count).IsEqualTo(1);

        using var settle = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(PortableTenant, "retry-flow", 1, "delayed", settle.Token);
        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(6);
        var seen = calls.ToArray();
        await Assert.That(seen.Select(static call => call.Attempt).ToArray()).IsEquivalentTo(new[] { 1, 2 });
        await Assert.That(Stopwatch.GetElapsedTime(seen[0].At, seen[1].At)).IsGreaterThan(TimeSpan.FromSeconds(3.9));
        await Assert.That(Volatile.Read(ref substeps)).IsEqualTo(1);
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1", PortableTenant)).IsEqualTo(0L);
    }

    /// <summary>
    /// A server that stops during the delay of a retry leaves the run parked, and the next server finds it and makes the
    /// next attempt. The start of the next server does not take the parked run for a run with no recovery binding.
    /// </summary>
    [Test]
    public async Task ARestartedServerMakesTheDelayedRetry()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var attempts = new ConcurrentQueue<int>();
        await using var worker = await StartRetryWorkerAsync((context, _) =>
        {
            attempts.Enqueue(context.Attempt);
            return context.Attempt == 1 ? throw new InvalidOperationException("The first attempt fails.") : ValueTask.CompletedTask;
        });
        await using (var first = await StartRetryHostAsync(db.ConnectionString, worker, RetryFlow("""{"maxAttempts":2,"delay":"PT6S"}""")))
        {
            await first.App.Services.GetRequiredService<ServerWorkflowRuntime>()
                .StartWorkflowAsync(PortableTenant, PortableStart("retry-flow", "restarted", count: 5));
            await WaitForCountAsync(db.ConnectionString, ParkedRetries, 1);
        }

        await using var second = await StartPortableHostAsync(db.ConnectionString, counter: null);
        var runtime = second.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(PortableTenant, "retry-flow", 1, "restarted", attach.Token);
        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(6);
        await Assert.That(attempts.ToArray()).IsEquivalentTo(new[] { 1, 2 });
    }

    /// <summary>
    /// A step that took an effect permit holds the lease of its carrier intent, not a kernel lease. Its delayed retry gives
    /// that lease back too, starts after the delay, and does not run the confirmed effect again.
    /// </summary>
    [Test]
    public async Task ADelayedRetryAfterAnEffectGivesTheCarrierLeaseBack()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(int Attempt, long At)>();
        int effects = 0;
        await using var worker = await StartRetryWorkerAsync(async (context, ct) =>
        {
            await context.ExecuteExternalEffectAsync("charge", "account", null, _ => ValueTask.FromResult(Interlocked.Increment(ref effects)), ct);
            calls.Enqueue((context.Attempt, Stopwatch.GetTimestamp()));
            if (context.Attempt == 1)
            {
                throw new InvalidOperationException("The first attempt fails after its effect.");
            }
        });
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, RetryFlow("""{"maxAttempts":2,"delay":"PT3S"}"""));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("retry-flow", "effect", count: 5));
        await WaitForCountAsync(db.ConnectionString, ParkedRetries, 1);
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1 AND lease_id IS NOT NULL", PortableTenant))
            .IsEqualTo(0L);
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(PortableTenant, "retry-flow", 1, "effect", attach.Token);
        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(6);
        var seen = calls.ToArray();
        await Assert.That(seen.Select(static call => call.Attempt).ToArray()).IsEquivalentTo(new[] { 1, 2 });
        await Assert.That(Stopwatch.GetElapsedTime(seen[0].At, seen[1].At)).IsGreaterThan(TimeSpan.FromSeconds(2.9));
        await Assert.That(Volatile.Read(ref effects)).IsEqualTo(1);
    }

    /// <summary>
    /// An effect moves the lease of the run to its carrier intent, and the next steps run under that lease. Each step
    /// begins at attempt one, also after a step that needed two attempts.
    /// </summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task EachStepAfterAnEffectBeginsAtItsFirstAttempt(bool firstStepRetries)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<string>();
        int effects = 0;
        await using var worker = await StartRetryWorkerAsync(async (context, ct) =>
        {
            calls.Enqueue($"{context.OperationKey}#{context.Attempt}");
            await context.ExecuteExternalEffectAsync("charge", "account", null, _ => ValueTask.FromResult(Interlocked.Increment(ref effects)), ct);
            if (firstStepRetries && context is { OperationKey: "charge0-5", Attempt: 1 })
            {
                throw new InvalidOperationException("The first attempt fails after its effect.");
            }
        });
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, Flow(
            "effects-flow",
            "charge0",
            Dispatch("charge0", "charge1", "finish", Result()),
            Dispatch("charge1", "charge2", "finish", Result()),
            Dispatch("charge2", "finish", "finish", Result())));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("effects-flow", "effects", count: 5));
        var finished = await AttachAsync(runtime, "effects-flow", "effects");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(8);
        await Assert.That(string.Join(' ', calls)).IsEqualTo(
            firstStepRetries ? "charge0-5#1 charge0-5#2 charge1-6#1 charge2-7#1" : "charge0-5#1 charge1-6#1 charge2-7#1");
        await Assert.That(Volatile.Read(ref effects)).IsEqualTo(3);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// The delayed retry of a step that took an effect permit gives its pool place back too. The run is <c>Waiting</c>, the
    /// one place of the pool runs other work, and the retry keeps its attempt number and can take one more permit. A
    /// server that stops during the delay changes none of this.
    /// </summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ADelayedRetryAfterAnEffectGivesThePlaceBack(bool restarted)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var attempts = new ConcurrentQueue<int>();
        int first = 0;
        int second = 0;
        await using var worker = await StartRetryWorkerAsync(async (context, ct) =>
        {
            attempts.Enqueue(context.Attempt);
            await context.ExecuteExternalEffectAsync("charge", "account", null, _ => ValueTask.FromResult(Interlocked.Increment(ref first)), ct);
            if (context.Attempt == 1)
            {
                throw new InvalidOperationException("The first attempt fails after its effect.");
            }

            await context.ExecuteExternalEffectAsync("notify", "account", null, _ => ValueTask.FromResult(Interlocked.Increment(ref second)), ct);
        });
        string workflows = string.Join(',', RetryFlow("""{"maxAttempts":2,"delay":"PT8S"}"""), ChainFlow());
        await using (var one = await StartRetryHostAsync(db.ConnectionString, worker, workflows, static opts => opts.DefaultPoolCapacity = 1))
        {
            var runtime = one.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart("retry-flow", "effect", count: 5));
            await WaitForCountAsync(db.ConnectionString, ParkedRetries, 1);
            await Assert.That(await CountAsync(db.ConnectionString, CountedPlaces, PortableTenant)).IsEqualTo(0L);

            await runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "other", count: 0));
            await Assert.That((await AttachAsync(runtime, "chain-flow", "other")).Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(await CountAsync(db.ConnectionString, ParkedRetries, PortableTenant)).IsEqualTo(1L);
            if (!restarted)
            {
                await FinishAsync(runtime);
                return;
            }
        }

        await using var two = await StartPortableHostAsync(db.ConnectionString, counter: null);
        worker.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = two.BaseUri;
        await FinishAsync(two.App.Services.GetRequiredService<ServerWorkflowRuntime>());

        async Task FinishAsync(ServerWorkflowRuntime runtime)
        {
            var finished = await AttachAsync(runtime, "retry-flow", "effect");
            await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
            await Assert.That(StateCount(finished)).IsEqualTo(6);
            await Assert.That(attempts.ToArray()).IsEquivalentTo(new[] { 1, 2 });
            await Assert.That((Volatile.Read(ref first), Volatile.Read(ref second))).IsEqualTo((1, 1));
            await WaitForCountAsync(db.ConnectionString, CountedPlaces, 0);
            await AssertNothingIsHeldAsync(db.ConnectionString);
        }
    }

    /// <summary>
    /// A resume dispatches the step again, as a restart does. When the pause came during the delay of a retry, the new
    /// dispatch begins at attempt one, and the policy limits its attempts with no number left out.
    /// </summary>
    [Test]
    public async Task AResumeAfterARetryDelayCountsTheAttemptsFromOne()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var attempts = new ConcurrentQueue<int>();
        await using var worker = await StartRetryWorkerAsync((context, _) =>
        {
            attempts.Enqueue(context.Attempt);
            throw new InvalidOperationException("Each attempt fails.");
        });
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, RetryFlow("""{"maxAttempts":4,"delay":"PT2S"}"""));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("retry-flow", "paused", count: 5));
        await WaitForCountAsync(db.ConnectionString, ParkedRetries, 1);

        _ = await runtime.PauseWorkflowAsync(PortableTenant, "retry-flow", 1, "paused");
        _ = await runtime.ResumeWorkflowAsync(PortableTenant, "retry-flow", 1, "paused");
        await WaitForCountAsync(db.ConnectionString, ParkedRetries, 1);
        await Assert.That(await CountAsync(db.ConnectionString, CountedPlaces, PortableTenant)).IsEqualTo(0L);
        var finished = await AttachAsync(runtime, "retry-flow", "paused");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(0);
        await Assert.That(string.Join(' ', attempts)).IsEqualTo("1 1 2 3 4");
    }

    /// <summary>The places of the tenant that the pools count.</summary>
    private const string CountedPlaces = "SELECT coalesce(sum(active_count), 0)::bigint FROM bifrost_allocation.pool_tenant_active WHERE tenant = $1";

    /// <summary>The runs whose retry waits in the queue of the pool with no lease.</summary>
    private const string ParkedRetries =
        """
        SELECT count(*)
        FROM bifrost_server.workflow_queue AS q
        JOIN bifrost_server.workflow_run AS r ON r.tenant = q.tenant AND r.workflow_name = q.workflow_name
         AND r.workflow_version = q.workflow_version AND r.scope = q.scope
        WHERE q.tenant = $1 AND q.queue_kind = 1 AND q.not_before > clock_timestamp() AND r.status = 'Waiting' AND r.lease_id IS NULL
        """;

    /// <summary>One dispatch of <c>add</c> with a retry policy, or with none, and an end.</summary>
    private static string RetryFlow(string? policy) =>
        $$$$"""
        {"key":{"name":"retry-flow","version":1},"stateSchema":"{{{{PortableSchema}}}}","entry":"charge","steps":[
         {{{{Dispatch("charge", "finish", "finish", Result(), policy is null ? null : "\"retry\":" + policy)}}}},
         {"kind":"End","key":"finish"}]}
        """;

    /// <summary>A worker whose <c>add</c> runs <paramref name="body"/> and then adds one to the count.</summary>
    private static Task<RunningApp> StartRetryWorkerAsync(Func<HandlerAttemptContext, CancellationToken, ValueTask> body) =>
        StartSdkWorkerAsync("retry-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, async (context, input, ct) =>
            {
                string operation = context.OperationKey;
                if (operation.StartsWith("charge", StringComparison.Ordinal))
                {
                    await body(context, ct);
                }

                return JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt32() + 1, tags = Array.Empty<int>() });
            }, PortableSchema, PortableSchema));

    /// <summary>Omit publication to author a short absolute deadline after the host and worker are ready.</summary>
    private static async Task<RunningApp> StartRetryHostAsync(
        string connectionString, RunningApp worker, string? workflows, Action<BifrostServerOptions>? configure = null)
    {
        var server = await StartPortableHostAsync(connectionString, counter: null, configure: configure);
        try
        {
            worker.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = server.BaseUri;
            await server.App.Services.GetRequiredService<ServerDeploymentRegistry>()
                .RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-retry", BaseUri = worker.BaseUri });
            if (workflows is not null)
            {
                await PublishAndActivateAsync(server.BaseUri, PortableProgram(workflows));
            }

            return server;
        }
        catch
        {
            await server.DisposeAsync();
            throw;
        }
    }
}
