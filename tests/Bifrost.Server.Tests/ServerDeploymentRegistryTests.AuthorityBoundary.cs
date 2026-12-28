// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.AuthorityBoundary.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The authority boundary of the server (DR-12, task 5.2). The server plans each run of a published program from the
/// state that it holds. A continuation that a worker returns and a <c>precomputedStart</c> that a caller sends change
/// nothing, and no frame between the server and a worker holds a value of the state that the job does not take.
/// </summary>
public sealed partial class ServerDeploymentRegistryTests
{
    private const string VaultSchema = "vault.v1";
    private const string CountSchema = "count.v1";
    private const string VaultShape =
        """{"closed":true,"properties":{"count":{"maximum":9007199254740991,"minimum":0,"type":"integer"},"secret":{"maxLength":64,"type":"string"}},"required":["count","secret"],"type":"object"}""";

    private const string CountShape =
        """{"closed":true,"properties":{"count":{"maximum":9007199254740991,"minimum":0,"type":"integer"}},"required":["count"],"type":"object"}""";

    private static readonly string VaultShapeDigest = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(VaultShape)));
    private static readonly string CountShapeDigest = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(CountShape)));

    /// <summary>
    /// A worker that returns a forged continuation with each result of a portable run changes nothing. The forged
    /// continuation asks for the end node with a count of 999999. The run still walks its three dispatches and ends with
    /// the count that the results give, the handler runs three times, and the server counts three discarded
    /// continuations and logs the deployment of the worker each time.
    /// </summary>
    /// <remarks>
    /// Broken control, run by hand: when the server keeps a continuation that it did not ask for and the portable path
    /// commits it, the run ends after its first step with the forged count, and the discard count stays at zero.
    /// </remarks>
    [Test]
    public async Task AWorkersContinuationChangesNothingOnAPortableRun()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        int handlerCalls = 0;
        var forgedState = MakeEnvelope(PortableSchema, 1, JsonSerializer.SerializeToElement(new { count = 999_999, tags = Array.Empty<int>() }));
        await using var worker = await StartSdkWorkerAsync("forging-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, (context, input, _) =>
            {
                Interlocked.Increment(ref handlerCalls);
                context.SetSpeculativeContinuation(new SpeculativeContinuationV1
                {
                    ExpectedRunRevision = 0,
                    NextState = forgedState,
                    NextNode = "finish",
                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                });
                return ValueTask.FromResult(JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt32() + 1, tags = Array.Empty<int>() }));
            }, PortableSchema, PortableSchema));
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var executor = server.App.Services.GetRequiredService<HttpStepExecutor>();
        var log = new CapturedLog();
        executor.Logger = log;
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-forging", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(ChainFlow()));

        long discardedBefore = executor.DiscardedContinuationCount;
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "forged", count: 0));
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(PortableTenant, "chain-flow", 1, "forged", attach.Token);

        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(StateCount(finished)).IsEqualTo(3);
        await Assert.That(Volatile.Read(ref handlerCalls)).IsEqualTo(3);
        await Assert.That(executor.DiscardedContinuationCount - discardedBefore).IsEqualTo(3L);
        await Assert.That(log.Lines.Count(static line => line.Contains("'dep-forging'", StringComparison.Ordinal) && line.Contains("'add'", StringComparison.Ordinal)))
            .IsEqualTo(3);
    }

    /// <summary>
    /// A caller that sends a forged <c>precomputedStart</c> for a published program changes nothing. The start is refused
    /// in process and over HTTP (400), as is a start that names a program deployment or a worker deployment, and no run
    /// is stored. The same start without the forged fields then runs the program from its entry to the count that the
    /// results give.
    /// </summary>
    /// <remarks>
    /// Before task 5.2 the forged start skipped the program and committed the forged state and node as a run of the
    /// worker path. Broken control, run by hand: without the refusal the first start stores a run.
    /// </remarks>
    [Test]
    public async Task ACallersPrecomputedStartChangesNothingOnAPublishedProgram()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartSdkWorkerAsync("precomputed-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, (_, input, _) => ValueTask.FromResult(
                JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt32() + 1, tags = Array.Empty<int>() })), PortableSchema, PortableSchema));
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-precomputed", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(ChainFlow()));

        var start = PortableStart("chain-flow", "precomputed", count: 0);
        var forged = start with
        {
            PrecomputedStart = new SpeculativeContinuationV1
            {
                ExpectedRunRevision = 0,
                NextState = MakeEnvelope(PortableSchema, 1, JsonSerializer.SerializeToElement(new { count = 999_999, tags = Array.Empty<int>() })),
                NextNode = "finish",
                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
            },
        };

        var refused = await Assert.ThrowsAsync<ArgumentException>(async () => await runtime.StartWorkflowAsync(PortableTenant, forged));
        await Assert.That(refused!.Message).Contains("precomputedStart");
        await Assert.That(async () => await runtime.StartWorkflowAsync(PortableTenant, start with { DeploymentId = "program:forged" })).Throws<ArgumentException>();
        await Assert.That(async () => await runtime.StartWorkflowAsync(PortableTenant, start with { DeploymentId = "dep-precomputed" })).Throws<ArgumentException>();
        await Assert.That(async () => await runtime.StartWorkflowBatchAsync(PortableTenant, [forged, forged with { Scope = "precomputed-2" }])).Throws<ArgumentException>();

        using (var http = PublisherClient(server.BaseUri))
        {
            using var response = await http.PostAsJsonAsync("/bifrost/v1/workflows:start", forged, ServerWireJson.Options);
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        }

        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1", PortableTenant)).IsEqualTo(0L);

        await runtime.StartWorkflowAsync(PortableTenant, start);
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(PortableTenant, "chain-flow", 1, "precomputed", attach.Token);
        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(finished.DeploymentId).StartsWith("program:");
        await Assert.That(StateCount(finished)).IsEqualTo(3);
    }

    /// <summary>
    /// No frame between the server and a worker holds a value of the state that the job does not take. The state of the
    /// program holds a secret marker, and each dispatch sends only the count. Every byte that the worker reads from the
    /// server and writes back, over its reusable sessions or single calls, is captured and searched for the marker.
    /// </summary>
    /// <remarks>
    /// Controls: the capture holds the count of each step, so it sees the frames, and the end state still holds the
    /// marker, so the server kept it. Broken control, run by hand: when the portable path sends the continuation context
    /// with each step, the request frames hold the marker and the test fails.
    /// </remarks>
    [Test]
    public async Task NoFrameBetweenTheServerAndAWorkerHoldsAMarkerOfTheState()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        const string Marker = "marker-7f3a9c51d2";
        var capture = new FrameCapture();
        await using var worker = await StartCapturingWorkerAsync("vault-worker", capture, builder => builder
            .AddJobContract(new HandlerJobContractV1
            {
                JobName = "add",
                JobVersion = 1,
                RequestSchemaId = CountSchema,
                RequestSchemaDigest = CountShapeDigest,
                ResultSchemaId = CountSchema,
                ResultSchemaDigest = CountShapeDigest,
            })
            .AddRawJobHandler("add", 1, (_, input, _) => ValueTask.FromResult(
                JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt32() + 40 })), CountSchema, CountSchema));
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-vault", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, VaultProgram());

        await runtime.StartWorkflowAsync(PortableTenant, new ServerWorkflowStartRequest
        {
            WorkflowName = "vault-flow",
            WorkflowVersion = 1,
            Scope = "vault",
            InitialState = MakeEnvelope(VaultSchema, 1, JsonSerializer.SerializeToElement(new { count = 1, secret = Marker })),
        });
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(PortableTenant, "vault-flow", 1, "vault", attach.Token);

        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(81);
        await Assert.That(((JsonElement)finished.State.Payload!).GetProperty("secret").GetString()).IsEqualTo(Marker);

        string sent = capture.Received();
        string returned = capture.Sent();
        await Assert.That(sent).Contains("\"count\":1").Because("the capture must see the request of the first step");
        await Assert.That(sent).Contains("\"count\":41").Because("the capture must see the request of the second step");
        await Assert.That(returned).Contains("\"count\":81").Because("the capture must see the result of the second step");
        await Assert.That(sent).DoesNotContain(Marker);
        await Assert.That(returned).DoesNotContain(Marker);
    }

    /// <summary>
    /// A signal-with-start of a published program takes the planner of the server, as a start does. The default handler
    /// address of the host is a worker, but the run is bound to the program, no <c>bindings:evaluate</c> call is sent,
    /// and the run walks its three dispatches with the signal stored for it. A signal-with-start that names a deployment
    /// is refused with nothing stored, and an operator restart that would move the program run to a worker is refused.
    /// </summary>
    /// <remarks>
    /// Broken control, run by hand: when signal-with-start skips the published path (as before this round), the start is
    /// evaluated on the default address, so the run is stored under deployment 'default' or the start fails, and the
    /// test fails on the deployment or the evaluation count.
    /// </remarks>
    [Test]
    public async Task ASignalWithStartOfAPublishedProgramTakesThePlannerOfTheServer()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        int handlerCalls = 0;
        await using var worker = await StartSdkWorkerAsync("sws-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, (_, input, _) =>
            {
                Interlocked.Increment(ref handlerCalls);
                return ValueTask.FromResult(JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt32() + 1, tags = Array.Empty<int>() }));
            }, PortableSchema, PortableSchema));
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null, configure: opts => opts.DefaultHandlerBaseUri = worker.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-sws", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(ChainFlow()));

        var request = new ServerWorkflowSignalWithStartRequest
        {
            WorkflowName = "chain-flow",
            WorkflowVersion = 1,
            Scope = "sws",
            InitialState = PortableStart("chain-flow", "sws", count: 0).InitialState,
            SignalName = "go",
            SignalDeduplicationId = "sws-1",
            SignalPayload = new { count = 7, tags = Array.Empty<int>() },
        };
        await Assert.That(async () => await runtime.SignalWithStartWorkflowAsync(PortableTenant, request with { DeploymentId = "dep-sws" })).Throws<ArgumentException>();
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1", PortableTenant)).IsEqualTo(0L);

        long evaluationsBefore = runtime.RemoteBindingBatchCount;
        var started = await runtime.SignalWithStartWorkflowAsync(PortableTenant, request);
        await Assert.That(started.DeploymentId).StartsWith("program:");
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var finished = await runtime.AttachWorkflowAsync(PortableTenant, "chain-flow", 1, "sws", attach.Token);
        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(3);
        await Assert.That(Volatile.Read(ref handlerCalls)).IsEqualTo(3);
        await Assert.That(runtime.RemoteBindingBatchCount - evaluationsBefore).IsEqualTo(0L);
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_signal WHERE tenant = $1", PortableTenant)).IsEqualTo(1L);

        await Assert.That(async () => await runtime.RestartWorkflowAsync(
            PortableTenant, "chain-flow", 1, "sws", new ServerWorkflowRestartRequest { FromNode = "one", TargetDeploymentId = "dep-sws" }))
            .Throws<DeploymentPreflightException>();
        var after = await runtime.QueryWorkflowStateAsync(PortableTenant, "chain-flow", 1, "sws");
        await Assert.That(after!.Generation).IsEqualTo(finished.Generation);
        await Assert.That(after.DeploymentId).IsEqualTo(finished.DeploymentId);
    }

    /// <summary>
    /// A host whose stop is cut short while a step of a portable run is in flight commits no outcome of that step (U-18).
    /// The stop gets a token that has already elapsed, and the host is disposed while the worker still holds the step,
    /// so the call ends with a transport error. The data source outlives the host, as a shared one does, so the store
    /// would take a commit. The run stays Running, and a second host recovers the step from its expired lease and
    /// finishes the run.
    /// </summary>
    /// <remarks>
    /// Broken control, run by hand: without the stop guard of the step loop, the transport error after the disposal is
    /// committed as an outcome of the step, and the run is not Running when the first host is gone.
    /// </remarks>
    [Test]
    public async Task AHostWhoseStopIsCutShortCommitsNoOutcomeOfTheStepInFlight()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        int attempts = 0;
        var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var neverReleased = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var worker = await StartSdkWorkerAsync("cut-short-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, async (_, input, ct) =>
            {
                if (Interlocked.Increment(ref attempts) == 1)
                {
                    entered.TrySetResult(true);
                    await neverReleased.Task.WaitAsync(ct);
                }

                return JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt32() + 1, tags = Array.Empty<int>() });
            }, PortableSchema, PortableSchema));
        var hostOne = await StartPortableHostAsync(db.ConnectionString, counter: null, configure: static opts => opts.StepLeaseDuration = TimeSpan.FromSeconds(2));
        var registry = hostOne.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-cut", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(hostOne.BaseUri, PortableProgram(ChainFlow()));
        await hostOne.App.Services.GetRequiredService<ServerWorkflowRuntime>().StartWorkflowAsync(PortableTenant, PortableStart("chain-flow", "cut", count: 0));
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(30));

        using (var elapsed = new CancellationTokenSource())
        {
            await elapsed.CancelAsync();
            try
            {
                await hostOne.App.StopAsync(elapsed.Token);
            }
            catch (OperationCanceledException)
            {
            }
        }

        await hostOne.App.DisposeAsync();
        await Assert.That(await ScalarTextAsync(db.ConnectionString, "SELECT status FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = 'cut'")).IsEqualTo("Running")
            .Because(await DecisionFailuresAsync(db.ConnectionString));

        await using var hostTwo = await StartPortableHostAsync(db.ConnectionString, counter: null, configure: static opts => opts.StepLeaseDuration = TimeSpan.FromSeconds(2));
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var finished = await hostTwo.App.Services.GetRequiredService<ServerWorkflowRuntime>().AttachWorkflowAsync(PortableTenant, "chain-flow", 1, "cut", attach.Token);
        await Assert.That(finished!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(3);
        await Assert.That(Volatile.Read(ref attempts)).IsEqualTo(4);
    }

    private static async Task<string?> ScalarTextAsync(string connectionString, string sql)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var read = new NpgsqlCommand(sql, connection);
        PgParamBuilder.For(read.Parameters).Text(PortableTenant);
        return await read.ExecuteScalarAsync() as string;
    }

    /// <summary>Starts a handler SDK worker whose every request and response byte is copied into <paramref name="capture"/>.</summary>
    private static async Task<RunningApp> StartCapturingWorkerAsync(string deploymentName, FrameCapture capture, Action<BifrostHandlerRegistry> configure)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(static kestrel => kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2));
        builder.Services.AddBifrostHandlerSdk(opts => opts.DeploymentName = deploymentName, configure);
        var app = builder.Build();
        app.Use(async (HttpContext http, RequestDelegate next) =>
        {
            http.Request.Body = new TeeStream(http.Request.Body, capture.Inbound);
            http.Response.Body = new TeeStream(http.Response.Body, capture.Outbound);
            await next(http);
        });
        app.MapBifrostHandlerSdk();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    /// <summary>A program whose state holds a count and a secret, and whose two dispatches of <c>add</c> take only the count.</summary>
    private static CompiledService VaultProgram()
    {
        static string Request() => "{\"kind\":\"object\",\"members\":{\"count\":" + Field("count") + "}}";
        static string VaultDispatch(string key, string success) =>
            $$$$"""
            {"kind":"Dispatch","key":"{{{{key}}}}","dispatch":{"job":{"name":"add","version":1},"request":{{{{Request()}}}},
             "operation":{"kind":"text","parts":[{"kind":"literal","value":{"type":"string","value":"{{{{key}}}}-"}},{"kind":"unary","op":"integer-to-string","operand":{{{{Field("count")}}}}}]},
             "deadline":{"kind":"literal","value":{"type":"instant","value":"9000-01-01T00:00:00.000Z"}}},
             "routes":[{"kind":"Success","label":"success","target":"{{{{success}}}}","expression":{{{{SetCount(Result("count"))}}}}},
                       {"kind":"Failure","label":"failure","target":"finish","expression":{{{{SetCount(Integer(0))}}}}},
                       {"kind":"Cancelled","label":"cancelled","target":"finish","expression":{{{{Field()}}}}},
                       {"kind":"Superseded","label":"superseded","target":"finish","expression":{{{{Field()}}}}},
                       {"kind":"ReviewRequired","label":"review","expression":{{{{Field()}}}}}]}
            """;
        string json = $$$$"""
            {"formatVersion":4,"serviceKey":"accounts",
             "schemas":[{"id":"{{{{VaultSchema}}}}","digest":"{{{{VaultShapeDigest}}}}","shape":{{{{VaultShape}}}}},
                        {"id":"{{{{CountSchema}}}}","digest":"{{{{CountShapeDigest}}}}","shape":{{{{CountShape}}}}}],
             "pools":[{"key":"main","ordering":"FirstInFirstOut","capacity":8,"perTenantConcurrency":8,"minimumCapacity":1,"maximumCapacity":8}],
             "jobs":[{"key":{"name":"add","version":1},"pool":"main","inputSchema":"{{{{CountSchema}}}}","resultSchema":"{{{{CountSchema}}}}","recovery":"Idempotent","receiptRetention":"PT86400S","handler":"accounts.add"}],
             "workflows":[{"key":{"name":"vault-flow","version":1},"stateSchema":"{{{{VaultSchema}}}}","entry":"one","steps":[
               {{{{VaultDispatch("one", "two")}}}},
               {{{{VaultDispatch("two", "finish")}}}},
               {"kind":"End","key":"finish"}]}],
             "schedules":[],"requiredCapabilities":[],"roleContracts":[],"imports":[]}
            """;
        var compilation = ServiceCompiler.CompileJson(json);
        return compilation.IsSuccess && compilation.Service is { } service
            ? service
            : throw new InvalidOperationException("The vault program did not compile: " + string.Join("; ", compilation.Diagnostics.Select(static d => $"{d.Code} {d.Path} {d.Message}")));
    }

    /// <summary>The bytes that a worker read from the server and wrote back to it.</summary>
    private sealed class FrameCapture
    {
        internal MemoryStream Inbound { get; } = new();

        internal MemoryStream Outbound { get; } = new();

        internal string Received()
        {
            lock (this.Inbound)
            {
                return Encoding.UTF8.GetString(this.Inbound.ToArray());
            }
        }

        internal string Sent()
        {
            lock (this.Outbound)
            {
                return Encoding.UTF8.GetString(this.Outbound.ToArray());
            }
        }
    }

    /// <summary>A stream that passes every read and write through and copies the bytes into a shared buffer.</summary>
    private sealed class TeeStream(Stream inner, MemoryStream copy) : Stream
    {
        public override bool CanRead => inner.CanRead;

        public override bool CanSeek => false;

        public override bool CanWrite => inner.CanWrite;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush() => inner.Flush();

        public override Task FlushAsync(CancellationToken cancellationToken) => inner.FlushAsync(cancellationToken);

        public override int Read(byte[] buffer, int offset, int count)
        {
            int read = inner.Read(buffer, offset, count);
            this.Copy(buffer.AsSpan(offset, read));
            return read;
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int read = await inner.ReadAsync(buffer, cancellationToken);
            this.Copy(buffer.Span[..read]);
            return read;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            this.ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override void Write(byte[] buffer, int offset, int count)
        {
            this.Copy(buffer.AsSpan(offset, count));
            inner.Write(buffer, offset, count);
        }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            this.Copy(buffer.Span);
            return inner.WriteAsync(buffer, cancellationToken);
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            this.WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        private void Copy(ReadOnlySpan<byte> bytes)
        {
            lock (copy)
            {
                copy.Write(bytes);
            }
        }
    }

    /// <summary>A logger that keeps each formatted line.</summary>
    private sealed class CapturedLog : ILogger
    {
        private readonly Lock gate = new();
        private readonly List<string> lines = [];

        internal IReadOnlyList<string> Lines
        {
            get
            {
                lock (this.gate)
                {
                    return [.. this.lines];
                }
            }
        }

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (this.gate)
            {
                this.lines.Add(formatter(state, exception));
            }
        }
    }
}
