// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.PortablePrograms.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Server.Sdk;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Services.Tests.Traces;
using Bifrost.Tests.Traces;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The server plans and composes published format 4 programs (DR-12, task 5.1). A portable run is planned in process
/// with the shared planner: it makes no <c>bindings:evaluate</c> call, each outcome commits from the resident state with
/// one lane call, a failed decision goes to review after one handler call, and a worker graph that the server cannot
/// run is refused at registration.
/// </summary>
public sealed partial class ServerDeploymentRegistryTests
{
    private const string PortableTenant = "tenant-portable";
    private const string PortableSchema = "acct.v1";
    private const string PortableShape =
        """{"closed":true,"properties":{"count":{"maximum":9007199254740991,"minimum":0,"type":"integer"},"tags":{"items":{"maximum":100,"minimum":0,"type":"integer"},"maxItems":4,"type":"array"}},"required":["count","tags"],"type":"object"}""";

    private static readonly string PortableShapeDigest = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(PortableShape)));

    /// <summary>
    /// A published program walks a step, a branch, a dispatch, an approval, a signal wait, a sleep and a loop to its end
    /// on the server. Its only job runs on a worker that states the pinned contract and has no workflow evaluator. The
    /// run makes no <c>bindings:evaluate</c> call, a signal payload that does not fit the pinned schema is refused at
    /// delivery with nothing stored, and the end state is the value that the expressions give.
    /// </summary>
    /// <remarks>
    /// Control: a run of a worker graph on the same server evaluates its start on its worker, and the counter of
    /// <c>bindings:evaluate</c> batches grows. So a count of zero for the portable run is a measurement, not a counter that never moves.
    /// </remarks>
    [Test]
    public async Task APublishedProgramRunsOnTheServerWithNoBindingEvaluation()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        int handlerCalls = 0;
        await using var worker = await StartSdkWorkerAsync("portable-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, (_, input, _) =>
            {
                Interlocked.Increment(ref handlerCalls);
                int count = input.GetProperty("count").GetInt32();
                return ValueTask.FromResult(JsonSerializer.SerializeToElement(new { count = count + 1000, tags = Array.Empty<int>() }));
            }, PortableSchema, PortableSchema));
        await using var server = await StartClientHostAsync(db.ConnectionString);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-portable-worker", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(PortableFlow()));

        long evaluationsBefore = runtime.RemoteBindingBatchCount;
        var started = await runtime.StartWorkflowAsync(PortableTenant, PortableStart("portable-flow", "all-primitives", count: 1));
        await Assert.That(started.DeploymentId).StartsWith("program:");

        var atGate = await WaitForRunAsync(runtime, "portable-flow", "all-primitives", static run => run.CurrentNode == "gate" && run.Status == ServerWorkflowRunStatus.Waiting);
        await Assert.That(StateCount(atGate)).IsEqualTo(1002);
        await Assert.That(Volatile.Read(ref handlerCalls)).IsEqualTo(1);

        Guid approval = await PendingApprovalAsync(db.ConnectionString, PortableTenant, "all-primitives");
        var decided = await runtime.DecideTenantApprovalAsync(
            PortableTenant, approval, Guid.NewGuid(), "approver-1", approved: true, new HashSet<string>(StringComparer.Ordinal) { "acct.approve" }, CancellationToken.None);
        await Assert.That(decided.Match(static _ => true, static _ => false, static _ => false, static () => false, static () => false)).IsTrue();
        await WaitForRunAsync(runtime, "portable-flow", "all-primitives", static run => run.CurrentNode == "wait" && run.Status == ServerWorkflowRunStatus.Waiting);

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(async () => await runtime.SignalWorkflowAsync(
            PortableTenant, "portable-flow", 1, "all-primitives", new ServerWorkflowSignalRequest { SignalName = "go", DeduplicationId = "go-unfit", Payload = new { other = 1 } }));
        await Assert.That(refused!.Message).Contains("does not fit the schema");
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_signal WHERE tenant = $1", PortableTenant)).IsEqualTo(0L);

        await runtime.SignalWorkflowAsync(
            PortableTenant, "portable-flow", 1, "all-primitives", new ServerWorkflowSignalRequest { SignalName = "go", DeduplicationId = "go-1", Payload = new { count = 5, tags = Array.Empty<int>() } });
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(PortableTenant, "portable-flow", 1, "all-primitives", attach.Token);
        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(1027);
        await Assert.That(Volatile.Read(ref handlerCalls)).IsEqualTo(1);
        await Assert.That(runtime.RemoteBindingBatchCount - evaluationsBefore).IsEqualTo(0L);

        await using var coordinator = await StartSdkWorkerAsync("portable-control", builder => builder
            .AddPortableServiceJson(BuildRoutedServiceJson())
            .AddWorkflowEvaluator("gated-flow", 1, "orders.state", 1, RoutedFlowEvaluator("approve")));
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-portable-control", BaseUri = coordinator.BaseUri });
        await runtime.StartWorkflowAsync(PortableTenant, new ServerWorkflowStartRequest { WorkflowName = "gated-flow", WorkflowVersion = 1, Scope = "control", InitialState = OrderState("start") });
        await Assert.That(runtime.RemoteBindingBatchCount - evaluationsBefore).IsGreaterThan(0L);
    }

    /// <summary>
    /// A portable run of three dispatches commits each outcome from the resident state of its grant: the start, two
    /// hand-offs and the end are four lane calls, and the host reads no snapshot of the run between them.
    /// </summary>
    [Test]
    public async Task EveryPortableOutcomeCommitsFromResidentStateInOneLaneCall()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var counter = new ExchangeCounter();
        await using var worker = await StartSdkWorkerAsync("portable-chain-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, (_, input, _) => ValueTask.FromResult(
                JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt32() + 1, tags = Array.Empty<int>() })), PortableSchema, PortableSchema));
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-portable-chain", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(ChainFlow()));
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "warm-up", count: 0));
        using (var warm = new CancellationTokenSource(TimeSpan.FromSeconds(30)))
        {
            await runtime.AttachWorkflowAsync(PortableTenant, "chain-flow", 1, "warm-up", warm.Token);
        }

        long mark = counter.Exchanges;
        long lanes = PortableLaneCalls(runtime, counter);
        long snapshots = counter.Count("read_workflow_snapshots_v1(");
        long evaluations = runtime.RemoteBindingBatchCount;
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "counted", count: 0));
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(PortableTenant, "chain-flow", 1, "counted", attach.Token);
        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(StateCount(finished)).IsEqualTo(3);
        string log = string.Join('\n', counter.Log.Skip((int)mark).Select(static line => line.Length <= 110 ? line : line[..110]));
        await Assert.That(PortableLaneCalls(runtime, counter) - lanes).IsEqualTo(4L).Because(log);
        await Assert.That(counter.Count("read_workflow_snapshots_v1(") - snapshots).IsEqualTo(0L).Because(log);
        await Assert.That(runtime.RemoteBindingBatchCount - evaluations).IsEqualTo(0L);
    }

    /// <summary>
    /// A decision of a published program that fails at run time moves the run to review after one call of the handler:
    /// a success reducer that reads an array element that is never there, and one whose sum overflows the range of its
    /// schema. The evidence of each failure is stored with the move, and no host runs the job again. The control is the
    /// same program with a reducer that holds: its run succeeds.
    /// </summary>
    [Test]
    public async Task AFailingReducerAndAnOverflowGoToReviewAfterOneHandlerCall()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        int handlerCalls = 0;
        await using var worker = await StartSdkWorkerAsync("portable-review-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, (_, input, _) =>
            {
                Interlocked.Increment(ref handlerCalls);
                return ValueTask.FromResult(JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt32(), tags = Array.Empty<int>() }));
            }, PortableSchema, PortableSchema));
        await using var server = await StartClientHostAsync(db.ConnectionString);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-portable-review", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(ReviewFlows()));

        foreach (var (workflow, expected) in new[]
        {
            ("missing-flow", ServerWorkflowRunStatus.ReviewRequired),
            ("overflow-flow", ServerWorkflowRunStatus.ReviewRequired),
            ("holding-flow", ServerWorkflowRunStatus.Succeeded),
        })
        {
            int before = Volatile.Read(ref handlerCalls);
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart(workflow, "review", count: 7));
            using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var settled = await runtime.AttachWorkflowAsync(PortableTenant, workflow, 1, "review", attach.Token);
            await Assert.That(settled!.Status).IsEqualTo(expected).Because(workflow);
            await Assert.That(Volatile.Read(ref handlerCalls) - before).IsEqualTo(1).Because(workflow);
        }

        await Assert.That(await CountAsync(
            db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_decision_failure WHERE tenant = $1 AND reason LIKE 'DecisionFailed:%'", PortableTenant))
            .IsEqualTo(2L);
        int settledCalls = Volatile.Read(ref handlerCalls);
        await runtime.RecoverInFlightWorkflowsAsync(CancellationToken.None);
        await runtime.WaitForRecoveredTasksAsync(CancellationToken.None);
        await Assert.That(Volatile.Read(ref handlerCalls)).IsEqualTo(settledCalls);
    }

    /// <summary>
    /// A local write of the program catalog drops the start views of the tenant, so the next start on this host uses the
    /// new pointer at once. The clock of the host never advances its monotonic time, so a view could only go stale
    /// through the drop: the starts before the activation find no program and leave that view, and the start just after
    /// the activation finds the program.
    /// </summary>
    /// <remarks>Broken control, run by hand: without the drop in the activate route, the second start finds no program.</remarks>
    [Test]
    public async Task ALocalProgramWriteDropsTheStartViewOfTheTenant()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartSdkWorkerAsync("portable-invalidate-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, (_, input, _) => ValueTask.FromResult(input), PortableSchema, PortableSchema));
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null, new FrozenMonotonicClock());
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-portable-invalidate", BaseUri = worker.BaseUri });

        var program = PortableProgram(ChainFlow());
        await Assert.That(async () => await runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "before", count: 0))).Throws<Exception>();
        await PublishAsync(server.BaseUri, program);
        await Assert.That(async () => await runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "published", count: 0))).Throws<Exception>();
        await ActivateAsync(server.BaseUri, program);
        var started = await runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "after", count: 0));
        await Assert.That(started.DeploymentId).StartsWith("program:");
    }

    /// <summary>
    /// A worker graph with a subworkflow is refused at registration, both through the deployment route and in process,
    /// because the server has no worker continuation for a child run. The same worker without that workflow registers.
    /// </summary>
    [Test]
    public async Task AWorkerGraphThatTheServerCannotRunIsRefusedAtRegistration()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var server = await StartClientHostAsync(db.ConnectionString);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var withChild = BuildWorkerGraphWithAChild();
        await using var refusedWorker = await StartSdkWorkerAsync("child-graph", builder => builder
            .AddPortableServiceJson(withChild.PortableJson)
            .AddWorkflowEvaluator("parent-flow", 1, "orders.state", 1, RoutedFlowEvaluator("approve")));

        var refusal = await Assert.ThrowsAsync<DeploymentPreflightException>(async () =>
            await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-child-graph", BaseUri = refusedWorker.BaseUri }));
        await Assert.That(refusal!.Message).Contains("is a subworkflow");
        await Assert.That(() => runtime.RegisterCompiledService("dep-child-in-process", withChild)).Throws<DeploymentPreflightException>();
        await Assert.That(() => registry.RegisterDeploymentAsync(
            PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "program:forged", BaseUri = refusedWorker.BaseUri }).AsTask()).Throws<DeploymentPreflightException>();

        await using var acceptedWorker = await StartSdkWorkerAsync("plain-graph", builder => builder
            .AddPortableServiceJson(BuildRoutedServiceJson())
            .AddWorkflowEvaluator("gated-flow", 1, "orders.state", 1, RoutedFlowEvaluator("approve")));
        var accepted = await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-plain-graph", BaseUri = acceptedWorker.BaseUri });
        await Assert.That(accepted.DeploymentId).IsEqualTo("dep-plain-graph");
    }

    private static readonly string[] PortableLaneFunctions =
    [
        "advance_leases_v2(",
        "hand_off_lease_v2(",
        "hand_off_v2(",
        "finish_carriers_v2(",
        "hand_off_cross_pool_v1(",
    ];

    private static long PortableLaneCalls(ServerWorkflowRuntime runtime, ExchangeCounter counter) =>
        PortableLaneFunctions.Sum(counter.Count) + runtime.KernelQueueClaimExchanges;

    /// <summary>The program host of <see cref="StartClientHostAsync"/>, with each statement of its data source counted.</summary>
    /// <param name="connectionString">The database.</param>
    /// <param name="counter">The counter of statements, or null.</param>
    /// <param name="clock">The clock of the host, or null for the system clock.</param>
    /// <param name="configure">More options of the server, or null.</param>
    private static async Task<RunningApp> StartPortableHostAsync(
        string connectionString, ExchangeCounter? counter, TimeProvider? clock = null, Action<BifrostServerOptions>? configure = null)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(static kestrel => kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2));
        builder.Services
            .AddAuthentication(ClientAuthScheme)
            .AddScheme<AuthenticationSchemeOptions, SdkBearerAuthHandler>(ClientAuthScheme, static _ => { });
        builder.Services.AddAuthorization(static authorization =>
            authorization.AddPolicy(ProgramPolicy, static policy => policy.RequireClaim("grant", "programs.publish")));
        var sourceBuilder = new NpgsqlDataSourceBuilder(connectionString);
        if (counter is not null)
        {
            var loggers = LoggerFactory.Create(logging => logging.SetMinimumLevel(LogLevel.Trace).AddProvider(counter));
            sourceBuilder.UseLoggerFactory(loggers);
            builder.Services.AddSingleton(loggers);
        }

        if (clock is not null)
        {
            builder.Services.AddSingleton(clock);
        }

        var source = sourceBuilder.Build();
        builder.Services.AddBifrostServer(_ => source, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.TenantClaimType = "bifrost:tenant";
            opts.ProgramAuthorizationPolicy = ProgramPolicy;
            opts.DefaultPoolCapacity = 16;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
            configure?.Invoke(opts);
        });

        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostServer();
        await app.StartAsync();
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    /// <summary>A clock whose monotonic time stands still, so that a cached view never reaches its refresh window.</summary>
    private sealed class FrozenMonotonicClock : TimeProvider
    {
        public override long GetTimestamp() => 1;
    }

    /// <summary>Every trace with a stored local outcome has a live server replay.</summary>
    public static IEnumerable<Func<string>> PublishedTraces() =>
        TraceFiles.LoadAll(typeof(ServerDeploymentRegistryTests).Assembly)
            .Where(static trace => trace.Golden.ContainsKey("local"))
            .Select<TraceDocument, Func<string>>(static trace => () => trace.Name);

    [Test]
    [MethodDataSource(nameof(PublishedTraces))]
    public async Task ServerComposesThePublishedGoldenProgram(string name)
    {
        var trace = TraceFiles.LoadAll(typeof(ServerDeploymentRegistryTests).Assembly).Single(item => item.Name == name);
        if (trace.Approvals.Contains("timeout", StringComparer.Ordinal))
        {
            trace = trace with
            {
                Workflows = [.. trace.Workflows.Select(workflow => workflow with
                {
                    Nodes = [.. workflow.Nodes.Select(node => node.Kind == "approval" ? node with { TimeoutSeconds = 1 } : node)],
                })],
            };
        }

        var legacy = TraceProgramBuilder.Build(trace);
        var lowered = TracePortableProgram.Lower(trace, legacy.Service, TraceMutation.None);
        string digest = lowered.Service.Graph.Schemas.Single().Digest;
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var operations = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var worker = legacy.Jobs.Length == 0 ? null : await StartSdkWorkerAsync("trace-worker", builder =>
        {
            foreach (var job in legacy.Jobs)
            {
                var definition = trace.Workflows.Single(w => w.Name == job.Workflow).Nodes.Single(node => node.Key == job.NodeKey);
                builder.AddJobContract(new HandlerJobContractV1
                {
                    JobName = job.Key.Name,
                    JobVersion = job.Key.Version,
                    RequestSchemaId = TraceProgramBuilder.NumberSchema,
                    RequestSchemaDigest = digest,
                    ResultSchemaId = TraceProgramBuilder.NumberSchema,
                    ResultSchemaDigest = digest,
                });
                int cursor = -1;
                builder.AddRawJobHandler(job.Key.Name, job.Key.Version, async (context, input, token) =>
                {
                    if (job.Compensation)
                    {
                        return input;
                    }

                    if (definition.Operation is not null)
                    {
                        operations.Enqueue(job.NodeKey + "=" + context.OperationKey);
                    }

                    if (trace.Name == "first-child-selection" && input.GetInt64() == 1)
                    {
                        await releaseFirst.Task.WaitAsync(TimeSpan.FromSeconds(20), token);
                    }

                    if (trace.Script[job.NodeKey][Interlocked.Increment(ref cursor)] != "ok")
                    {
                        throw new InvalidOperationException("Scripted failure of " + job.NodeKey);
                    }

                    long value = (input.GetInt64() + definition.Add) % TraceEval.Modulus;
                    return JsonSerializer.SerializeToElement(value);
                }, TraceProgramBuilder.NumberSchema, TraceProgramBuilder.NumberSchema);
            }
        });

        await using var server = await StartClientHostAsync(db.ConnectionString, legacy.PoolName);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        if (worker is not null)
        {
            await registry.RegisterDeploymentAsync(PortableTenant,
                new ServerRegisterDeploymentRequest { DeploymentId = "trace-worker", BaseUri = worker.BaseUri });
        }

        await PublishAndActivateAsync(server.BaseUri, lowered.Service);
        var programs = runtime.Programs!;
        var resolution = await programs.ResolveStartAsync(PortableTenant, trace.Workflow, CancellationToken.None);
        var published = resolution.Match<ResolvedProgram.Published?>(
            static (program, _) => program.Match<ResolvedProgram.Published?>(static _ => null, static found => found),
            static () => null,
            static () => null);
        var held = programs.Program(published!);
        var functions = WorkflowProgramResolver.For(held.Catalog).FunctionsOf(held.Activation)!;
        functions.Observer = function =>
        {
            string binding = lowered.LegacyIds[function.Id];
            calls.Enqueue(binding);
            if (binding == "t.main.collect.select" && calls.Count(call => call == binding) == 4)
            {
                releaseFirst.TrySetResult();
            }
        };
        long before = runtime.RemoteBindingBatchCount;
        await runtime.StartWorkflowAsync(PortableTenant, new ServerWorkflowStartRequest
        {
            WorkflowName = trace.Workflow,
            WorkflowVersion = 1,
            Scope = trace.Name,
            InitialState = MakeEnvelope(TraceProgramBuilder.NumberSchema, 1, JsonSerializer.SerializeToElement(trace.Initial)),
        });
        if (trace.Approvals is ["approved" or "rejected"])
        {
            var id = await PendingApprovalAsync(db.ConnectionString, PortableTenant, trace.Name);
            var decided = await runtime.DecideTenantApprovalAsync(
                PortableTenant, id, Guid.NewGuid(), "trace-approver", trace.Approvals[0] == "approved",
                new HashSet<string>(StringComparer.Ordinal) { "approvers" }, CancellationToken.None);
            await Assert.That(decided.Match(static _ => true, static _ => false, static _ => false, static () => false, static () => false)).IsTrue();
        }

        foreach (var (node, signal) in trace.Signals)
        {
            if (signal.StartsWith("deliver:", StringComparison.Ordinal))
            {
                await runtime.SignalWorkflowAsync(PortableTenant, trace.Workflow, 1, trace.Name, new ServerWorkflowSignalRequest
                {
                    SignalName = trace.Workflows.SelectMany(static wf => wf.Nodes).Single(n => n.Key == node).SignalName!,
                    DeduplicationId = "trace-signal",
                    Payload = JsonSerializer.Deserialize<JsonElement>(signal["deliver:".Length..]),
                });
            }
        }

        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var finished = await runtime.AttachWorkflowAsync(PortableTenant, trace.Workflow, 1, trace.Name, attach.Token)
            ?? throw new InvalidOperationException($"The server lost the run of {trace.Name}.");
        await Assert.That(runtime.RemoteBindingBatchCount - before).IsEqualTo(0L);
        var observed = new TraceObservation
        {
            Terminal = finished.Status switch
            {
                ServerWorkflowRunStatus.Succeeded => "Success",
                ServerWorkflowRunStatus.Failed => "Failure",
                var other => other.ToString(),
            },
            State = ((JsonElement)finished.State.Payload!).GetInt64(),
            Operations = [.. operations],
            RolledBack = await CountAsync(db.ConnectionString,
                "SELECT count(*) FROM bifrost_server.workflow_rollback WHERE tenant = $1 AND completed", PortableTenant) == 1,
            Calls = trace.Unordered ? [.. calls.Order(StringComparer.Ordinal)] : [.. calls],
        };
        await TraceChecks.AssertEqualAsync(trace.Golden["local"], observed, trace.Name);
    }

    private static HandlerJobContractV1 PortableContract() => new()
    {
        JobName = "add",
        JobVersion = 1,
        RequestSchemaId = PortableSchema,
        RequestSchemaDigest = PortableShapeDigest,
        ResultSchemaId = PortableSchema,
        ResultSchemaDigest = PortableShapeDigest,
    };

    private static ServerWorkflowStartRequest PortableStart(string workflow, string scope, int count) => new()
    {
        WorkflowName = workflow,
        WorkflowVersion = 1,
        Scope = scope,
        InitialState = MakeEnvelope(PortableSchema, 1, JsonSerializer.SerializeToElement(new { count, tags = Array.Empty<int>() })),
    };

    private static async Task<string> DecisionFailuresAsync(string connectionString)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var read = new NpgsqlCommand(
            "SELECT coalesce(string_agg(node_key || ': ' || reason, ' | '), 'none') FROM bifrost_server.workflow_decision_failure WHERE tenant = $1", connection);
        read.Parameters.AddWithValue(PortableTenant);
        return (string)(await read.ExecuteScalarAsync())!;
    }

    private static int StateCount(ServerWorkflowSnapshot run) =>
        ((JsonElement)run.State.Payload!).GetProperty("count").GetInt32();

    private static async Task<ServerWorkflowSnapshot> WaitForRunAsync(
        ServerWorkflowRuntime runtime, string workflow, string scope, Func<ServerWorkflowSnapshot, bool> reached)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        while (true)
        {
            if (await runtime.QueryWorkflowStateAsync(PortableTenant, workflow, 1, scope, timeout.Token) is { } run && reached(run))
            {
                return run;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(20), timeout.Token);
        }
    }

    private static async Task PublishAndActivateAsync(Uri baseUri, CompiledService program)
    {
        await PublishAsync(baseUri, program);
        await ActivateAsync(baseUri, program);
    }

    private static async Task PublishAsync(Uri baseUri, CompiledService program)
    {
        using var http = PublisherClient(baseUri);
        await new BifrostClient(http).PublishProgramAsync(new ProgramPublishRequestV1 { Format = 4, Digest = program.Digest, Document = program.PortableJson });
    }

    private static async Task ActivateAsync(Uri baseUri, CompiledService program)
    {
        using var http = PublisherClient(baseUri);
        await new BifrostClient(http).ActivateProgramAsync(
            new ProgramActivateRequestV1 { ServiceSchema = "accounts", ServiceKey = program.Graph.ServiceKey, Digest = program.Digest });
    }

    private static HttpClient PublisherClient(Uri baseUri)
    {
        var http = CreateHttp2Client(baseUri, PortableTenant);
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", $"{PortableTenant}|publisher-1|programs.publish");
        return http;
    }

    private const string EmissionShape =
        """{"closed":true,"properties":{"count":{"maximum":9007199254740991,"minimum":0,"type":"integer"},"emissionId":{"type":"string"}},"required":["count","emissionId"],"type":"object"}""";

    private static readonly string EmissionDigest = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(EmissionShape)));
    private static readonly string EmissionDeclaration =
        $$$""",{"id":"acct.done","digest":"{{{EmissionDigest}}}","shape":{{{EmissionShape}}}}""";

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task PublishedEmissionCommitsWithTheEndAndRelaysAfterRestart(bool restart)
    {
        const string emitting = """
            {"key":{"name":"notify-flow","version":1},"stateSchema":"acct.v1","entry":"finish","steps":[
             {"kind":"End","key":"finish","emit":{"messageSchema":"acct.done","messageVersion":1,
              "projection":{"kind":"object","members":{"emissionId":{"kind":"field","input":"receipt","path":["emissionId"]},
              "count":{"kind":"field","input":"state","path":["count"]}}}}}]}
            """;
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var emitter = new ServerEmitter();
        await using (var host = await StartClientHostAsync(db.ConnectionString, configure: Configure))
        {
            await PublishAndActivateAsync(host.BaseUri, PortableProgram(emitting, emits: true));
            var runtime = host.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            if (restart)
            {
                await host.App.Services.GetRequiredKeyedService<DurableTerminalMessages>(typeof(ServerProgramPlanner)).Relay.StopAsync();
            }

            var result = await runtime.StartWorkflowAsync(PortableTenant, PortableStart("notify-flow", "notification", 27));
            await Assert.That(result.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(runtime.RemoteBindingBatchCount).IsEqualTo(0L);
            await Assert.That(await CountAsync(db.ConnectionString,
                "SELECT count(*) FROM bifrost_server.workflow_emission_receipt WHERE tenant=$1 AND revision=1", PortableTenant)).IsEqualTo(1L);
            if (restart)
            {
                await Assert.That(emitter.Delivered.Task.IsCompleted).IsFalse();
            }
            else
            {
                await VerifyAsync();
            }
        }

        if (restart)
        {
            await using var second = await StartClientHostAsync(db.ConnectionString, configure: Configure);
            await VerifyAsync();
        }

        void Configure(IServiceCollection services)
        {
            services.AddSingleton<ITerminalOutboxEmitter>(emitter);
            services.AddWorkflowTerminalMessage("acct.done", 1, EmissionDigest,
                (System.Text.Json.Serialization.Metadata.JsonTypeInfo<ServerNotice>)JsonSerializerOptions.Web.GetTypeInfo(typeof(ServerNotice)));
        }

        async Task VerifyAsync()
        {
            var notice = await emitter.Delivered.Task.WaitAsync(TimeSpan.FromSeconds(15));
            await Assert.That(notice.Count).IsEqualTo(27);
            await using var connection = new NpgsqlConnection(db.ConnectionString);
            await connection.OpenAsync();
            await using var read = new NpgsqlCommand(
                "SELECT emission_id FROM bifrost_server.workflow_emission_receipt WHERE tenant=$1 AND relay_state=1", connection);
            read.Parameters.AddWithValue(PortableTenant);
            await Assert.That((Guid)(await read.ExecuteScalarAsync())!).IsEqualTo(notice.EmissionId);
        }
    }

    private sealed record ServerNotice(Guid EmissionId, int Count) : IWorkflowTerminalMessage;

    private sealed class ServerEmitter : ITerminalOutboxEmitter
    {
        internal TaskCompletionSource<ServerNotice> Delivered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Uri ValidateRoute(Type messageType, string schema) => new("local://notices");

        public Task ConfigureTransportAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task StageInContextAsync(WorkflowTransactionContext context, IWorkflowTerminalMessage message, Uri expectedDestination,
            ReadOnlyMemory<byte> expectedBodyUtf8, CancellationToken cancellationToken = default) => throw new InvalidOperationException();

        public Task<IOutboxFlushHandle> StageInTransactionAsync(NpgsqlTransaction transaction, IWorkflowTerminalMessage message,
            Uri expectedDestination, ReadOnlyMemory<byte> expectedBodyUtf8, Func<ValueTask>? observeEnvelopeStaged = null,
            CancellationToken cancellationToken = default)
        {
            if (transaction.Connection is null || JsonSerializer.Deserialize<ServerNotice>(expectedBodyUtf8.Span, JsonSerializerOptions.Web) != (ServerNotice)message)
            {
                throw new InvalidOperationException("The relay requires the committed bytes and a live transaction.");
            }

            return Task.FromResult<IOutboxFlushHandle>(new Flush(this, (ServerNotice)message));
        }

        private sealed class Flush(ServerEmitter emitter, ServerNotice notice) : IOutboxFlushHandle
        {
            public Task FlushAsync(CancellationToken cancellationToken = default)
            {
                emitter.Delivered.TrySetResult(notice);
                return Task.CompletedTask;
            }
        }
    }

    /// <summary>Compiles a format 4 program of one job, <c>add</c>, over the state schema <c>acct.v1</c>, with the given workflows.</summary>
    private static CompiledService PortableProgram(string workflows, bool emits = false)
    {
        string json = $$$$"""
            {"formatVersion":4,"serviceKey":"accounts",
             "schemas":[{"id":"{{{{PortableSchema}}}}","digest":"{{{{PortableShapeDigest}}}}","shape":{{{{PortableShape}}}}}{{{{(emits ? EmissionDeclaration : string.Empty)}}}}],
             "pools":[{"key":"default","ordering":"FirstInFirstOut","capacity":8,"perTenantConcurrency":8,"minimumCapacity":1,"maximumCapacity":8}],
             "jobs":[{"key":{"name":"add","version":1},"pool":"default","inputSchema":"{{{{PortableSchema}}}}","resultSchema":"{{{{PortableSchema}}}}","recovery":"Idempotent","receiptRetention":"PT86400S","handler":"accounts.add"}],
             "workflows":[{{{{workflows}}}}],
             "schedules":[],"requiredCapabilities":[],"roleContracts":[],"imports":[]}
            """;
        var compilation = ServiceCompiler.CompileJson(json);
        return compilation.IsSuccess && compilation.Service is { } service
            ? service
            : throw new InvalidOperationException("The portable program did not compile: " + string.Join("; ", compilation.Diagnostics.Select(static d => $"{d.Code} {d.Path} {d.Message}")));
    }

    private static string Field(params string[] path) =>
        "{\"kind\":\"field\",\"input\":\"state\",\"path\":[" + string.Join(',', path.Select(static p => "\"" + p + "\"")) + "]}";

    private static string Integer(long value) => "{\"kind\":\"literal\",\"value\":{\"type\":\"integer\",\"value\":" + value + "}}";

    private static string Add(string left, string right) => "{\"kind\":\"binary\",\"op\":\"add\",\"left\":" + left + ",\"right\":" + right + "}";

    private static string SetCount(string value) =>
        "{\"kind\":\"update\",\"target\":" + Field() + ",\"set\":[{\"path\":[\"count\"],\"value\":" + value + "}]}";

    private static string Dispatch(string key, string success, string failure, string successExpression) =>
        $$$$"""
        {"kind":"Dispatch","key":"{{{{key}}}}","dispatch":{"job":{"name":"add","version":1},"request":{{{{Field()}}}},
         "operation":{"kind":"text","parts":[{"kind":"literal","value":{"type":"string","value":"{{{{key}}}}-"}},{"kind":"unary","op":"integer-to-string","operand":{{{{Field("count")}}}}}]},
         "deadline":{"kind":"literal","value":{"type":"instant","value":"9000-01-01T00:00:00.000Z"}}},
         "routes":[{"kind":"Success","label":"success","target":"{{{{success}}}}","expression":{{{{successExpression}}}}},
                   {"kind":"Failure","label":"failure","target":"{{{{failure}}}}","expression":{{{{SetCount(Integer(0))}}}}},
                   {"kind":"Cancelled","label":"cancelled","target":"{{{{failure}}}}","expression":{{{{Field()}}}}},
                   {"kind":"Superseded","label":"superseded","target":"{{{{failure}}}}","expression":{{{{Field()}}}}},
                   {"kind":"ReviewRequired","label":"review","expression":{{{{Field()}}}}}]}
        """;

    private static string Result(params string[] path) =>
        "{\"kind\":\"field\",\"input\":\"result\",\"path\":[" + string.Join(',', path.Select(static p => "\"" + p + "\"")) + "]}";

    /// <summary>A step, a branch, a dispatch, an approval, a signal, a sleep and a loop, in that order.</summary>
    private static string PortableFlow() =>
        $$$$"""
        {"key":{"name":"portable-flow","version":1},"stateSchema":"{{{{PortableSchema}}}}","entry":"bump","steps":[
         {"kind":"Step","key":"bump","routes":[{"kind":"Next","label":"next","target":"route"}],"expression":{{{{SetCount(Add(Field("count"), Integer(1)))}}}}},
         {"kind":"Branch","key":"route","routes":[
           {"kind":"Case","label":"large","target":"finish","expression":{"kind":"binary","op":"greater-than","left":{{{{Field("count")}}}},"right":{{{{Integer(100)}}}}}},
           {"kind":"Otherwise","label":"otherwise","target":"charge"}]},
         {{{{Dispatch("charge", "gate", "finish", Result())}}}},
         {"kind":"Approval","key":"gate","approvalGrant":"acct.approve","routes":[
           {"kind":"Approved","label":"approved","target":"wait"},{"kind":"Rejected","label":"rejected","target":"finish"}]},
         {"kind":"Signal","key":"wait","timeout":"PT3600S","signal":{"signalName":"go","payloadSchema":"{{{{PortableSchema}}}}"},"routes":[
           {"kind":"TimedOut","label":"timed-out","target":"finish","expression":{{{{Field()}}}}},
           {"kind":"Signaled","label":"signaled","target":"nap","expression":{{{{SetCount(Add(Field("count"), "{\"kind\":\"field\",\"input\":\"payload\",\"path\":[\"count\"]}"))}}}}}]},
         {"kind":"Sleep","key":"nap","routes":[{"kind":"Next","label":"next","target":"loop"}],"duration":{"kind":"literal","value":{"type":"duration","value":"PT0.001S"}}},
         {"kind":"Loop","key":"loop","maxIterations":2,"routes":[
           {"kind":"Iterate","label":"again","target":"inc","expression":{"kind":"literal","value":{"type":"boolean","value":true}}},
           {"kind":"Exit","label":"done","target":"finish"}]},
         {"kind":"Step","key":"inc","routes":[{"kind":"Next","label":"next","target":"loop"}],"expression":{{{{SetCount(Add(Field("count"), Integer(10)))}}}}},
         {"kind":"End","key":"finish"}]}
        """;

    /// <summary>Three dispatches of <c>add</c> and an end.</summary>
    private static string ChainFlow() =>
        $$$$"""
        {"key":{"name":"chain-flow","version":1},"stateSchema":"{{{{PortableSchema}}}}","entry":"one","steps":[
         {{{{Dispatch("one", "two", "finish", Result())}}}},
         {{{{Dispatch("two", "three", "finish", Result())}}}},
         {{{{Dispatch("three", "finish", "finish", Result())}}}},
         {"kind":"End","key":"finish"}]}
        """;

    /// <summary>
    /// Three workflows that dispatch <c>add</c> once. The success reducer of <c>missing-flow</c> reads the fourth tag of
    /// the result, which the worker never returns, and the one of <c>overflow-flow</c> adds the largest integer of the
    /// schema to the count. The reducer of <c>holding-flow</c> takes the result.
    /// </summary>
    private static string ReviewFlows()
    {
        string missing = SetCount("{\"kind\":\"binary\",\"op\":\"index\",\"left\":" + Result("tags") + ",\"right\":" + Integer(3) + "}");
        string overflow = SetCount(Add(Field("count"), Integer(9007199254740991)));
        static string Flow(string name, string reducer) =>
            $$$$"""
            {"key":{"name":"{{{{name}}}}","version":1},"stateSchema":"{{{{PortableSchema}}}}","entry":"charge","steps":[
             {{{{Dispatch("charge", "finish", "finish", reducer)}}}},
             {"kind":"End","key":"finish"}]}
            """;
        return string.Join(',', Flow("missing-flow", missing), Flow("overflow-flow", overflow), Flow("holding-flow", Result()));
    }

    /// <summary>A worker graph whose <c>parent-flow</c> calls <c>child-flow</c> as a subworkflow.</summary>
    private static CompiledService BuildWorkerGraphWithAChild()
    {
        var compilation = ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "orders-children",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(new VersionedKey("child-flow", 1), "orders.state", "done", [new NodeDefinition("done", NodeKind.End, [])]),
                new WorkflowDefinition(
                    new VersionedKey("parent-flow", 1),
                    "orders.state",
                    "call",
                    [
                        new NodeDefinition(
                            "call",
                            NodeKind.Subworkflow,
                            [new EdgeDefinition(EdgeKind.Next, "next", "done")],
                            Subworkflow: new SubworkflowDefinition(
                                new VersionedKey("child-flow", 1),
                                new BindingReference("orders.child-input", ["orders.state"], "orders.state"),
                                new BindingReference("orders.child-done", ["orders.state", "orders.state"], "orders.state"))),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        });
        return compilation.IsSuccess && compilation.Service is { } service
            ? service
            : throw new InvalidOperationException("The child graph did not compile: " + string.Join("; ", compilation.Diagnostics.Select(static d => $"{d.Code} {d.Path} {d.Message}")));
    }

    /// <summary>One rule of <c>docs/operations/portable-alerts.json</c>.</summary>
    /// <param name="Name">The name of the rule.</param>
    /// <param name="Kind">Either <c>sql</c> or <c>metric</c>.</param>
    /// <param name="Query">The query of a sql rule.</param>
    /// <param name="Threshold">The value above which the rule fires.</param>
    private sealed record AlertRule(string Name, string Kind, string? Query, double Threshold);

    /// <summary>Reads the alert rules that the product documents.</summary>
    private static Dictionary<string, AlertRule> LoadAlertRules()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
        {
            directory = directory.Parent;
        }

        string path = Path.Combine(directory?.FullName ?? throw new InvalidOperationException("The repository root was not found."), "docs", "operations", "portable-alerts.json");
        using var document = JsonDocument.Parse(File.ReadAllText(path));
        return document.RootElement.GetProperty("rules").EnumerateArray().Select(static rule => new AlertRule(
            rule.GetProperty("name").GetString()!,
            rule.GetProperty("kind").GetString()!,
            rule.TryGetProperty("query", out var query) ? query.GetString() : null,
            rule.GetProperty("threshold").GetDouble())).ToDictionary(static rule => rule.Name, StringComparer.Ordinal);
    }

    /// <summary>Runs the query of a sql rule and says whether the rule fires.</summary>
    private static async Task<bool> AlertFiresAsync(string connectionString, AlertRule rule)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var read = new NpgsqlCommand(rule.Query, connection);
        return (double)(await read.ExecuteScalarAsync())! > rule.Threshold;
    }

    private static async Task ExecuteAlertSetupAsync(string connectionString, string sql, params object[] values)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (object value in values)
        {
            command.Parameters.AddWithValue(value);
        }

        await command.ExecuteNonQueryAsync();
    }

    /// <summary>
    /// The five alert rules that read the database each stay quiet on a healthy store and fire when their condition is
    /// made: a ready queue row that waits, an approval that is past its timeout, a live run whose program is gone, a
    /// run in review, and a terminal message that the relay has not sent. The runs are real: a run at an approval and a
    /// run that the server moved to review. The server stops before the rows are changed, so that no sweep answers
    /// them first. The first control is the empty store, and each condition is checked before and after its change.
    /// </summary>
    /// <remarks>Broken control, run by hand: with the predicate of one rule changed, for example <c>relay_state = 1</c>, that rule stays quiet after its change and the test fails.</remarks>
    [Test]
    public async Task EachSqlAlertRuleFiresOnItsConditionAndIsQuietWithout()
    {
        var rules = LoadAlertRules();
        string[] sqlRules = ["WorkflowQueueAge", "OverdueTimers", "MissingPrograms", "OpenReviews", "RelayLag"];
        foreach (string name in sqlRules)
        {
            await Assert.That(rules[name].Kind).IsEqualTo("sql");
        }

        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        string connection = db.ConnectionString;
        await using (var worker = await StartSdkWorkerAsync("portable-alert-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, (_, input, _) => ValueTask.FromResult(
                JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt32() + 1, tags = Array.Empty<int>() })), PortableSchema, PortableSchema)))
        await using (var server = await StartClientHostAsync(connection))
        {
            var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
            await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-portable-alert", BaseUri = worker.BaseUri });
            await PublishAndActivateAsync(server.BaseUri, PortableProgram(string.Join(',', PortableFlow(), ReviewFlows())));
            foreach (string name in sqlRules)
            {
                await Assert.That(await AlertFiresAsync(connection, rules[name])).IsFalse().Because(name + " fires on a store with no run.");
            }

            await runtime.StartWorkflowAsync(PortableTenant, PortableStart("portable-flow", "alert-gate", count: 1));
            await WaitForRunAsync(runtime, "portable-flow", "alert-gate", static run => run.CurrentNode == "gate" && run.Status == ServerWorkflowRunStatus.Waiting);
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart("missing-flow", "alert-review", count: 7));
            await WaitForRunAsync(runtime, "missing-flow", "alert-review", static run => run.Status == ServerWorkflowRunStatus.ReviewRequired);
        }

        foreach (string name in sqlRules.Where(static name => name != "OpenReviews"))
        {
            await Assert.That(await AlertFiresAsync(connection, rules[name])).IsFalse().Because(name + " fires on a healthy run at an approval.");
        }

        await Assert.That(await AlertFiresAsync(connection, rules["OpenReviews"])).IsTrue().Because("A run in review is open.");

        await ExecuteAlertSetupAsync(
            connection,
            "INSERT INTO bifrost_server.workflow_queue (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at) VALUES ('main', $1, 'portable-flow', 1, 'alert-queue', $2, clock_timestamp() - interval '10 minutes')",
            PortableTenant,
            Guid.NewGuid());
        await Assert.That(await AlertFiresAsync(connection, rules["WorkflowQueueAge"])).IsTrue();

        await ExecuteAlertSetupAsync(
            connection,
            "UPDATE bifrost_server.workflow_approval SET timeout_at = clock_timestamp() - interval '10 minutes' WHERE tenant = $1 AND scope = 'alert-gate' AND status = 'Pending'",
            PortableTenant);
        await Assert.That(await AlertFiresAsync(connection, rules["OverdueTimers"])).IsTrue();

        await ExecuteAlertSetupAsync(
            connection,
            "INSERT INTO bifrost_server.workflow_emission_receipt (emission_id, tenant, scope, generation, workflow_name, workflow_version, end_node, revision, message_schema, message_version, codec_digest, payload_digest, payload, recorded_at, relay_state) VALUES ($2, $1, 'alert-gate', 1, 'portable-flow', 1, 'finish', 1, 'alert.v1', 1, 'c', 'd', '{}'::jsonb, clock_timestamp() - interval '10 minutes', 0)",
            PortableTenant,
            Guid.NewGuid());
        await Assert.That(await AlertFiresAsync(connection, rules["RelayLag"])).IsTrue();

        await ExecuteAlertSetupAsync(connection, "DELETE FROM bifrost_server.portable_program_pointer WHERE tenant = $1", PortableTenant);
        await ExecuteAlertSetupAsync(connection, "DELETE FROM bifrost_server.portable_program WHERE tenant = $1", PortableTenant);
        await Assert.That(await AlertFiresAsync(connection, rules["MissingPrograms"])).IsTrue();
    }
}
