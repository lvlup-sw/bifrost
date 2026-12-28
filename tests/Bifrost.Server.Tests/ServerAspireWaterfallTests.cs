// =============================================================================
// <copyright file="ServerAspireWaterfallTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Server.Tests;

[NotInParallel]
public sealed class ServerAspireWaterfallTests
{
    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
    };

    [Test]
    public async Task ServerAndHandlerWiredViaAspireVariablesEmitContiguousDistributedTraceWaterfall()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        var recordedActivities = new ConcurrentBag<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source =>
                source.Name is BifrostServerTelemetry.ActivitySourceName
                or BifrostHandlerSdkTelemetry.ActivitySourceName
                or "Bifrost.Server.Tests.Waterfall",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => recordedActivities.Add(activity),
        };
        ActivitySource.AddActivityListener(listener);
        using var testRootSource = new ActivitySource("Bifrost.Server.Tests.Waterfall");

        await using var server = await StartServerHostAsync(db.ConnectionString);
        var worker = server.OwnWorker(await StartSdkWorkerWithServerUrlAsync(server.BaseUri, BuildPortableServiceJson()));

        using var http = CreateHttp2Client(server.BaseUri, "tenant-waterfall");
        var reg = await http.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = "dep-waterfall-v1",
                BaseUri = worker.BaseUri,
            }));
        await Assert.That(reg.StatusCode).IsEqualTo(HttpStatusCode.Created);

        ActivityTraceId expectedTraceId;
        using (var root = testRootSource.StartActivity("caller.start_workflow", ActivityKind.Client))
        {
            await Assert.That(root).IsNotNull();
            expectedTraceId = root!.TraceId;

            using var startReq = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/workflows:start")
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                Content = JsonContent(new ServerWorkflowStartRequest
                {
                    WorkflowName = "waterfall-flow",
                    WorkflowVersion = 1,
                    Scope = "wf-trace-1",
                    InitialState = MakeEnvelope("wf.state", 1, JsonSerializer.SerializeToElement(new { orderId = "ord-trace-1" }, WireOptions)),
                }),
            };
            startReq.Headers.TryAddWithoutValidation("traceparent", root.Id);

            using var startResp = await http.SendAsync(startReq);
            await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

            var attachResp = await http.GetAsync("/bifrost/v1/workflows/waterfall-flow/1:attach?scope=wf-trace-1");
            var settled = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
                await attachResp.Content.ReadAsStreamAsync(),
                WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        }

        var allSpans = recordedActivities.ToArray();
        var serverSpans = allSpans
            .Where(a => a.Source.Name == BifrostServerTelemetry.ActivitySourceName)
            .ToArray();
        var sdkSpans = allSpans
            .Where(a => a.Source.Name == BifrostHandlerSdkTelemetry.ActivitySourceName)
            .ToArray();

        await Assert.That(serverSpans.Any(a => a.OperationName == "bifrost.server.ingress.workflow_start" && a.TraceId == expectedTraceId))
            .IsTrue();
        await Assert.That(sdkSpans.Any(a => a.OperationName == "bifrost.sdk.step.execute")).IsTrue();
        await Assert.That(sdkSpans.Any(a => a.OperationName == "bifrost.sdk.effect.authorize")).IsTrue();
        await Assert.That(sdkSpans.Any(a => a.OperationName == "bifrost.sdk.effect.observe")).IsTrue();
        await Assert.That(serverSpans.Any(a => a.OperationName == "bifrost.server.effect.authorize")).IsTrue();
        await Assert.That(serverSpans.Any(a => a.OperationName == "bifrost.server.effect.observe")).IsTrue();

        var contiguousStepSpans = sdkSpans
            .Where(step => step.OperationName == "bifrost.sdk.step.execute")
            .Where(step => sdkSpans.Any(a => a.OperationName == "bifrost.sdk.effect.authorize" && a.TraceId == step.TraceId && a.ParentSpanId == step.SpanId))
            .Where(step => sdkSpans.Any(a => a.OperationName == "bifrost.sdk.effect.observe" && a.TraceId == step.TraceId && a.ParentSpanId == step.SpanId))
            .ToArray();
        await Assert.That(contiguousStepSpans.Length).IsGreaterThan(0);
    }

    private static string BuildPortableServiceJson() =>
        (ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "waterfall-svc",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("waterfall-flow", 1),
                    "wf.state",
                    "charge",
                    [
                        new NodeDefinition(
                            "charge",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "done")],
                            Function: new BindingReference("wf.charge", ["wf.state"], "wf.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        }).Service ?? throw new InvalidOperationException("Expected non-null value.")).PortableJson;

    private static StateEnvelopeV1 MakeEnvelope(string schemaId, int version, JsonElement payload) =>
        new()
        {
            SchemaId = schemaId,
            SchemaVersion = version,
            Digest = ServerStepStore.ComputePrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };

    private static ByteArrayContent JsonContent<T>(T value)
    {
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(value, WireOptions);
        var content = new ByteArrayContent(bytes);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return content;
    }

    private static HttpClient CreateHttp2Client(Uri baseUri, string tenant)
    {
        var client = new HttpClient(new SocketsHttpHandler { EnableMultipleHttp2Connections = true }, disposeHandler: true)
        {
            BaseAddress = baseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        client.DefaultRequestHeaders.Add("X-Bifrost-Tenant", tenant);
        return client;
    }

    private static async Task<RunningApp> StartServerHostAsync(string connectionString)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultPoolCapacity = 16;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
        });
        var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task<RunningApp> StartSdkWorkerWithServerUrlAsync(Uri serverBaseUri, string serviceJson)
    {
        string? priorEnv = Environment.GetEnvironmentVariable("BIFROST_SERVER_URL");
        Environment.SetEnvironmentVariable("BIFROST_SERVER_URL", serverBaseUri.ToString());
        try
        {
            var builder = WebApplication.CreateSlimBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
            });
            builder.Services.AddBifrostHandlerSdk(
                opts => opts.DeploymentName = "orders-v1",
                registry =>
                {
                    registry
                        .AddPortableServiceJson(serviceJson)
                        .AddWorkflowEvaluator("waterfall-flow", 1, "wf.state", 1, (item, _) =>
                        {
                            if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                            {
                                return ValueTask.FromResult(new BindingEvaluateResultV1
                                {
                                    ItemId = item.ItemId,
                                    Succeeded = true,
                                    Continuation = new SpeculativeContinuationV1
                                    {
                                        ExpectedRunRevision = 0,
                                        NextState = item.CurrentState ?? throw new InvalidOperationException("Expected non-null value."),
                                        NextNode = "charge",
                                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                        NextDispatch = new StagedDispatchIntentV1
                                        {
                                            JobName = "waterfall-charge-job",
                                            JobVersion = 1,
                                            Request = new { amount = 500 },
                                            RequestSchemaId = "wf.req",
                                            OperationKey = "op-waterfall-1",
                                            DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                        },
                                    },
                                });
                            }

                            return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                        })
                        .AddRawJobHandler("waterfall-charge-job", 1, async (ctx, _, ct) =>
                        {
                            string memo = await ctx.RunAsync("memo-1", _ => ValueTask.FromResult("ok"), cancellationToken: ct);
                            string receipt = await ctx.ExecuteExternalEffectAsync(
                                "charge-card",
                                "stripe://charges",
                                new { amount = 500 },
                                _ => ValueTask.FromResult("ch_waterfall_1"),
                                ct);
                            var doneState = MakeEnvelope("wf.state", 1, JsonSerializer.SerializeToElement(new { memo, receipt }, WireOptions));
                            ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = (ctx.ContinuationContext ?? throw new InvalidOperationException("Expected non-null value.")).ExpectedRunRevision,
                                NextState = doneState,
                                NextNode = null,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            });
                            return JsonSerializer.SerializeToElement(new { receipt }, WireOptions);
                        });
                });
            var app = builder.Build();
            app.MapBifrostHandlerSdk();
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
            return new RunningApp(app, new Uri(app.Urls.First()));
        }
        finally
        {
            Environment.SetEnvironmentVariable("BIFROST_SERVER_URL", priorEnv);
        }
    }

    private sealed record RunningApp(WebApplication App, Uri BaseUri) : IAsyncDisposable
    {
        private RunningApp? worker;

        /// <summary>The server must close its pooled HTTP/2 sessions before the worker can stop accepting streams.</summary>
        /// <param name="instance">The worker that serves this server's requests.</param>
        /// <returns>The worker for this test.</returns>
        public RunningApp OwnWorker(RunningApp instance) => this.worker = instance;

        public async ValueTask DisposeAsync()
        {
            await using var worker = this.worker;
            await this.App.StopAsync();
            await this.App.DisposeAsync();
        }
    }

    private sealed class PrivateDatabase : IAsyncDisposable
    {
        private readonly string adminConnectionString;
        private readonly string dbName;

        private PrivateDatabase(string adminConnectionString, string dbName, string connectionString)
        {
            this.adminConnectionString = adminConnectionString;
            this.dbName = dbName;
            this.ConnectionString = connectionString;
        }

        public string ConnectionString { get; }

        public static async Task<PrivateDatabase> CreateAsync(string baseConnectionString)
        {
            string dbName = $"bifrost_asp_{Guid.NewGuid():N}";
            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConnectionString))
            {
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), conn);
                await cmd.ExecuteNonQueryAsync();
            }

            var builder = new NpgsqlConnectionStringBuilder(baseConnectionString) { Database = dbName };
            return new PrivateDatabase(baseConnectionString, dbName, builder.ConnectionString);
        }

        public async ValueTask DisposeAsync()
        {
            WorkflowConnectionScope.ClearPool(this.ConnectionString);

            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConnectionString);
            var conn = connScope.Connection;
            await using var cmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.dbName)} WITH (FORCE)", conn);
            await cmd.ExecuteNonQueryAsync();
        }
    }
}
