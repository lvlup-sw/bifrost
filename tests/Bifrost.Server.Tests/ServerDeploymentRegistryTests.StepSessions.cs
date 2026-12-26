// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.StepSessions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Bifrost.Server.Tests;

/// <summary>
/// Reusable step sessions of portable runs (DR-15, task 5.3). A run keeps its HTTP/2 stream from step to step, a stream
/// goes back to the pool of its endpoint when the run changes deployment, a stream has a maximum age, and a stream that
/// is closed and replaced, or that carries the next step, delivers no frame of an attempt that has ended.
/// </summary>
public sealed partial class ServerDeploymentRegistryTests
{
    /// <summary>
    /// A portable run of three steps opens one stream and runs its three steps on it. Four runs at the same time each
    /// keep their own stream: the worker sees the three steps of each run on one stream, and the server opens at most
    /// one stream for each run.
    /// </summary>
    /// <remarks>
    /// Broken control, run by hand: when the run gives its stream back to the pool after each step instead of keeping
    /// it, another run can take it during the commit of the step, and a run then uses two streams. The sequential first
    /// run passes on the code before task 5.3, because the pool gives the same stream back. The concurrent runs and the
    /// control are what show that the run keeps its stream.
    /// </remarks>
    [Test]
    public async Task APortableRunOfThreeStepsOpensOneStream()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var probe = new SessionProbe();
        await using var worker = await StartSessionWorkerAsync("session-worker", probe, capture: null, builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, (_, input, _) =>
            {
                int count = input.GetProperty("count").GetInt32();
                probe.Record(count / 100, count);
                return ValueTask.FromResult(JsonSerializer.SerializeToElement(new { count = count + 1, tags = Array.Empty<int>() }));
            }, PortableSchema, PortableSchema));
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var executor = server.App.Services.GetRequiredService<HttpStepExecutor>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-session", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(ChainFlow()));

        long opened = executor.OpenedSessionCount;
        long reused = executor.ReusedSessionExecutionCount;
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "single", count: 0));
        using (var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30)))
        {
            var finished = await runtime.AttachWorkflowAsync(PortableTenant, "chain-flow", 1, "single", attach.Token);
            await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(StateCount(finished)).IsEqualTo(3);
        }

        await Assert.That(executor.OpenedSessionCount - opened).IsEqualTo(1L);
        await Assert.That(executor.ReusedSessionExecutionCount - reused).IsEqualTo(2L);
        await Assert.That(probe.SessionRequests).IsEqualTo(1);
        await Assert.That(probe.StreamsOf(0).Count).IsEqualTo(1);

        opened = executor.OpenedSessionCount;
        await Task.WhenAll(Enumerable.Range(1, 4).Select(run => runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", $"run-{run}", count: run * 100)).AsTask()));
        for (int run = 1; run <= 4; run++)
        {
            using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var finished = await runtime.AttachWorkflowAsync(PortableTenant, "chain-flow", 1, $"run-{run}", attach.Token);
            await Assert.That(StateCount(finished!)).IsEqualTo((run * 100) + 3);
            await Assert.That(probe.StepsOf(run)).IsEqualTo(3).Because($"run {run}");
            await Assert.That(probe.StreamsOf(run).Count).IsEqualTo(1).Because($"run {run} ran on {string.Join(", ", probe.StreamsOf(run))}");
        }

        await Assert.That(executor.OpenedSessionCount - opened).IsLessThanOrEqualTo(4L);
    }

    /// <summary>
    /// A run that alternates between two deployments opens two streams, one to each. Each stream goes back to the pool
    /// of its endpoint when the run moves to the other deployment, and the run takes it again from there.
    /// </summary>
    /// <remarks>
    /// Broken control, run by hand: when the server closes the stream of a run that changes deployment instead of giving
    /// it back to its pool, the run opens four streams.
    /// </remarks>
    [Test]
    public async Task ARunThatAlternatesBetweenTwoDeploymentsOpensTwoStreams()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var addProbe = new SessionProbe();
        var bumpProbe = new SessionProbe();
        await using var adder = await StartSessionWorkerAsync("adder", addProbe, capture: null, builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, (_, input, _) => ValueTask.FromResult(
                JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt32() + 1, tags = Array.Empty<int>() })), PortableSchema, PortableSchema));
        await using var bumper = await StartSessionWorkerAsync("bumper", bumpProbe, capture: null, builder => builder
            .AddJobContract(PortableContract() with { JobName = "bump" })
            .AddRawJobHandler("bump", 1, (_, input, _) => ValueTask.FromResult(
                JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt32() + 10, tags = Array.Empty<int>() })), PortableSchema, PortableSchema));
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var executor = server.App.Services.GetRequiredService<HttpStepExecutor>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-adder", BaseUri = adder.BaseUri });
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-bumper", BaseUri = bumper.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, AlternatingProgram());

        long opened = executor.OpenedSessionCount;
        long reused = executor.ReusedSessionExecutionCount;
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("alternating-flow", "alternate", count: 0));
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(PortableTenant, "alternating-flow", 1, "alternate", attach.Token);

        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(22);
        await Assert.That(executor.OpenedSessionCount - opened).IsEqualTo(2L);
        await Assert.That(executor.ReusedSessionExecutionCount - reused).IsEqualTo(2L);
        await Assert.That(addProbe.SessionRequests).IsEqualTo(1);
        await Assert.That(bumpProbe.SessionRequests).IsEqualTo(1);
    }

    /// <summary>
    /// A stream has a maximum age, and a stream that is closed and replaced delivers no frame from its old run. The
    /// first step moves the session clock of the server to the maximum age, so the server closes that stream after the
    /// step and the second and third steps run on a new one. In the second step, the handler sends a heartbeat through
    /// the context of the first step, whose stream is closed. In the third step, it sends one through the context of
    /// the second step, whose stream now carries the third step. Both are refused, and no byte of either leaves the
    /// worker, while the heartbeat of the live third attempt reaches the stream. The first two attempts write no frame of
    /// their own, so their contexts hold no write gate.
    /// </summary>
    /// <remarks>
    /// Before task 5.3 the stream had no maximum age, so the run used one stream, and the heartbeat of the ended second
    /// attempt was written onto the stream of the third step, where the server took it as a frame of the third step.
    /// Broken controls, run by hand: with no age check the server opens one stream; without the end mark of the attempt
    /// context the stale heartbeat of the second step is in the frames.
    /// </remarks>
    [Test]
    public async Task AStreamHasAMaximumAgeAndAReplacedStreamDeliversNothingFromItsOldRun()
    {
        await Assert.That(() => new BifrostServerOptions { StepSessionMaxAge = TimeSpan.FromMilliseconds(999) }).Throws<ArgumentOutOfRangeException>();
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var maxAge = TimeSpan.FromMinutes(1);
        var clock = new SteppedMonotonicClock();
        var probe = new SessionProbe();
        var capture = new FrameCapture();
        var contexts = new ConcurrentDictionary<int, HandlerAttemptContext>();
        var refusals = new ConcurrentQueue<string>();
        await using var worker = await StartSessionWorkerAsync("aging-worker", probe, capture, builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, async (context, input, cancellationToken) =>
            {
                int count = input.GetProperty("count").GetInt32();
                probe.Record(0, count);
                contexts[count] = context;
                if (count == 0)
                {
                    clock.Advance(maxAge);
                }
                else
                {
                    try
                    {
                        await contexts[count - 1].HeartbeatAsync($"stale-from-step-{count - 1}", cancellationToken);
                    }
                    catch (InvalidOperationException refused)
                    {
                        refusals.Enqueue(refused.Message);
                    }

                    if (count == 2)
                    {
                        await context.HeartbeatAsync("live-step-2", cancellationToken);
                    }
                }

                return JsonSerializer.SerializeToElement(new { count = count + 1, tags = Array.Empty<int>() });
            }, PortableSchema, PortableSchema));
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null, configure: opts => opts.StepSessionMaxAge = maxAge);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var executor = server.App.Services.GetRequiredService<HttpStepExecutor>();
        executor.SessionClock = clock;
        await Assert.That(executor.StepSessionMaxAge).IsEqualTo(maxAge);
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-aging", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(ChainFlow()));

        long opened = executor.OpenedSessionCount;
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "aging", count: 0));
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(PortableTenant, "chain-flow", 1, "aging", attach.Token);

        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(StateCount(finished)).IsEqualTo(3);
        await Assert.That(executor.OpenedSessionCount - opened).IsEqualTo(2L).Because($"the worker saw the streams {string.Join(", ", probe.StreamOfEachStep(0))}");
        await Assert.That(probe.SessionRequests).IsEqualTo(2);
        var streams = probe.StreamOfEachStep(0);
        await Assert.That(streams[1]).IsNotEqualTo(streams[0]);
        await Assert.That(streams[2]).IsEqualTo(streams[1]);

        string frames = capture.Sent();
        await Assert.That(frames).Contains("live-step-2").Because("the capture must see the heartbeat of a live attempt");
        await Assert.That(frames).DoesNotContain("stale-from-step-1");
        await Assert.That(frames).DoesNotContain("stale-from-step-0");
        await Assert.That(refusals.Count).IsEqualTo(2).Because(string.Join(" | ", refusals));
    }

    /// <summary>Starts a handler SDK worker that counts its session requests and names the stream of each attempt.</summary>
    private static async Task<RunningApp> StartSessionWorkerAsync(
        string deploymentName, SessionProbe probe, FrameCapture? capture, Action<BifrostHandlerRegistry> configure)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(static kestrel => kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2));
        builder.Services.AddBifrostHandlerSdk(opts => opts.DeploymentName = deploymentName, configure);
        var app = builder.Build();
        app.Use(async (HttpContext http, RequestDelegate next) =>
        {
            if (http.Request.Path.Value?.EndsWith("/steps:session", StringComparison.Ordinal) == true)
            {
                probe.Enter(http.TraceIdentifier);
            }

            if (capture is not null)
            {
                http.Request.Body = new TeeStream(http.Request.Body, capture.Inbound);
                http.Response.Body = new TeeStream(http.Response.Body, capture.Outbound);
            }

            await next(http);
        });
        app.MapBifrostHandlerSdk();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    /// <summary>A program of two jobs, <c>add</c> and <c>bump</c>, whose one workflow calls them in turn, twice each.</summary>
    private static CompiledService AlternatingProgram()
    {
        static string Bump(string key, string success) =>
            Dispatch(key, success, "finish", Result()).Replace("{\"name\":\"add\",\"version\":1}", "{\"name\":\"bump\",\"version\":1}", StringComparison.Ordinal);
        string json = $$$$"""
            {"formatVersion":4,"serviceKey":"accounts",
             "schemas":[{"id":"{{{{PortableSchema}}}}","digest":"{{{{PortableShapeDigest}}}}","shape":{{{{PortableShape}}}}}],
             "pools":[{"key":"main","ordering":"FirstInFirstOut","capacity":8,"perTenantConcurrency":8,"minimumCapacity":1,"maximumCapacity":8}],
             "jobs":[{"key":{"name":"add","version":1},"pool":"main","inputSchema":"{{{{PortableSchema}}}}","resultSchema":"{{{{PortableSchema}}}}","recovery":"Idempotent","receiptRetention":"PT86400S","handler":"accounts.add"},
                     {"key":{"name":"bump","version":1},"pool":"main","inputSchema":"{{{{PortableSchema}}}}","resultSchema":"{{{{PortableSchema}}}}","recovery":"Idempotent","receiptRetention":"PT86400S","handler":"accounts.bump"}],
             "workflows":[{"key":{"name":"alternating-flow","version":1},"stateSchema":"{{{{PortableSchema}}}}","entry":"a1","steps":[
               {{{{Dispatch("a1", "b1", "finish", Result())}}}},
               {{{{Bump("b1", "a2")}}}},
               {{{{Dispatch("a2", "b2", "finish", Result())}}}},
               {{{{Bump("b2", "finish")}}}},
               {"kind":"End","key":"finish"}]}],
             "schedules":[],"requiredCapabilities":[],"roleContracts":[],"imports":[]}
            """;
        var compilation = ServiceCompiler.CompileJson(json);
        return compilation.IsSuccess && compilation.Service is { } service
            ? service
            : throw new InvalidOperationException("The alternating program did not compile: " + string.Join("; ", compilation.Diagnostics.Select(static d => $"{d.Code} {d.Path} {d.Message}")));
    }

    /// <summary>A clock whose monotonic time is the system time plus an offset that a test moves forward.</summary>
    private sealed class SteppedMonotonicClock : TimeProvider
    {
        private long offset;

        public override long GetTimestamp() => Stopwatch.GetTimestamp() + Interlocked.Read(ref this.offset);

        public void Advance(TimeSpan by) => Interlocked.Add(ref this.offset, (long)(by.TotalSeconds * Stopwatch.Frequency));
    }

    /// <summary>Counts the session requests of a worker and records the stream of each attempt, by run.</summary>
    private sealed class SessionProbe
    {
        private readonly AsyncLocal<string?> stream = new();
        private readonly ConcurrentQueue<(int Run, int Count, string Stream)> attempts = new();
        private int sessionRequests;

        public int SessionRequests => Volatile.Read(ref this.sessionRequests);

        public void Enter(string streamId)
        {
            Interlocked.Increment(ref this.sessionRequests);
            this.stream.Value = streamId;
        }

        public void Record(int run, int count) => this.attempts.Enqueue((run, count, this.stream.Value ?? "no-session"));

        public int StepsOf(int run) => this.attempts.Count(a => a.Run == run);

        public IReadOnlyList<string> StreamsOf(int run) => [.. this.attempts.Where(a => a.Run == run).Select(static a => a.Stream).Distinct()];

        public IReadOnlyList<string> StreamOfEachStep(int run) => [.. this.attempts.Where(a => a.Run == run).OrderBy(static a => a.Count).Select(static a => a.Stream)];
    }
}
