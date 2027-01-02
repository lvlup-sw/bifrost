// =============================================================================
// <copyright file="BifrostHandlerSdkRemediationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Server.Sdk.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed class BifrostHandlerSdkRemediationTests
{
    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
        TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
    };

    [Test]
    public async Task OrdinaryMemoSchemaCannotBeMistakenForAnOperationReservation()
    {
        var value = JsonElement.Parse("true");
        var ordinary = new HandlerMemoEntryV1
        {
            StepKey = "ordinary", SchemaId = "bifrost:operation-quota.v1",
            Value = value, Digest = ServerStepStore.ComputePrefixedSha256(value),
        };
        var remote = new RemoteAttemptStepMemoizer("tenant", "effect", "lease",
            [ordinary, ordinary with { StepKey = "reservation", Metered = true }]);
        var key = new RemoteAttemptStepKey { Tenant = "tenant", EffectScope = "effect", StepKey = "ordinary" };
        await Assert.That((await remote.TryReadAsync(key, ordinary.SchemaId))?.GetBoolean()).IsTrue();
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await remote.TryReadAsync(key with { StepKey = "reservation" }));
    }

    [Test]
    public async Task UntrustedCallbackHeaderIsIgnoredAndDefaultMemoizerRequiresConfiguredServerBaseUri()
    {
        int attackerCallbackHits = 0;
        await using var attackerApp = await StartRawHttp2AppAsync(endpoints =>
        {
            endpoints.MapFallback(context =>
            {
                Interlocked.Increment(ref attackerCallbackHits);
                context.Response.StatusCode = StatusCodes.Status200OK;
                return Task.CompletedTask;
            });
        });

        await using var workerDefault = await StartSdkWorkerAsync(
            opts => opts.DeploymentName = "strict-memo-worker",
            registry =>
            {
                registry.AddJobHandler<SampleInput, SampleOutput>(
                    "memo-job",
                    1,
                    async (ctx, input, ct) =>
                    {
                        int v = await ctx.RunAsync(
                            "step-a",
                            _ => ValueTask.FromResult(input.Amount + 1),
                            cancellationToken: ct);
                        return new SampleOutput(v);
                    });
            });

        using var client = CreateHttp2Client(workerDefault.BaseUri);
        using var stepReq = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/steps:execute")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = JsonContent(BuildStepExecuteRequest("memo-job", new SampleInput(10))),
        };
        stepReq.Headers.TryAddWithoutValidation("X-Bifrost-Callback-Base", attackerApp.BaseUri.ToString());

        using var stepResp = await client.SendAsync(stepReq);
        await Assert.That(stepResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        string ndjson = await stepResp.Content.ReadAsStringAsync();

        await Assert.That(attackerCallbackHits).IsEqualTo(0);
        await Assert.That(ndjson).Contains("\"outcome\":\"failed\"");
        await Assert.That(ndjson).Contains("InvalidOperationException");

        await using var workerOptIn = await StartSdkWorkerAsync(
            opts =>
            {
                opts.DeploymentName = "stream-memo-worker";
                opts.AllowUnacknowledgedStreamMemos = true;
            },
            registry =>
            {
                registry.AddJobHandler<SampleInput, SampleOutput>(
                    "memo-job",
                    1,
                    async (ctx, input, ct) =>
                    {
                        int v = await ctx.RunAsync(
                            "step-a",
                            _ => ValueTask.FromResult(input.Amount + 5),
                            cancellationToken: ct);
                        return new SampleOutput(v);
                    });
            });

        using var optInClient = CreateHttp2Client(workerOptIn.BaseUri);
        using var optInResp = await optInClient.PostAsync(
            "/bifrost/v1/steps:execute",
            JsonContent(BuildStepExecuteRequest("memo-job", new SampleInput(10))));
        string optInNdjson = await optInResp.Content.ReadAsStringAsync();
        await Assert.That(optInNdjson).Contains("\"kind\":\"memo\"");
        await Assert.That(optInNdjson).Contains("\"outcome\":\"succeeded\"");
    }

    [Test]
    public async Task BindingsEvaluateHonorsExplicitTargetSchemaVersionIsolatesItemCancellationAndDispatchesStandaloneBindings()
    {
        int? observedAdjustedTargetVersion = null;
        await using var worker = await StartSdkWorkerAsync(
            opts => opts.DeploymentName = "bindings-remediation-worker",
            registry =>
            {
                registry
                    .AddUpcaster(new StateV1ToV2Upcaster())
                    .AddUpcaster(new StateV2ToV3Upcaster())
                    .AddBindingEvaluator("orders.tier-key", (item, _) =>
                    {
                        JsonElement arg = item.Arguments[0] is JsonElement el
                            ? el
                            : JsonSerializer.SerializeToElement(item.Arguments[0], WireOptions);
                        string tier = arg.GetProperty("tier").GetString()!;
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            FairnessKey = "tier:" + tier,
                        });
                    })
                    .AddBindingEvaluator("orders.local-timeout", (_, _) =>
                        throw new TaskCanceledException("Simulated internal HTTP timeout inside binding"))
                    .AddWorkflowEvaluator("order-flow", 1, "orders.state", 3, (item, _) =>
                    {
                        observedAdjustedTargetVersion = item.TargetSchemaVersion;
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 1,
                                NextState = item.CurrentState ?? throw new InvalidOperationException("Expected non-null value."),
                                NextNode = item.CurrentNode,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    });
            });

        using var client = CreateHttp2Client(worker.BaseUri);
        JsonElement v1State = JsonSerializer.SerializeToElement(new { amountCents = 4200 }, WireOptions);
        string nowIso = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture);

        var resp = await client.PostAsync(
            "/bifrost/v1/bindings:evaluate",
            JsonContent(new BindingEvaluateBatchRequestV1
            {
                ProtocolVersion = "1.0",
                DeploymentId = "bindings-remediation-worker",
                GraphDigest = new string('a', 64),
                Items =
                [
                    new BindingEvaluateItemV1
                    {
                        ItemId = "item-upcast-v2",
                        EvaluateKind = BindingEvaluateKindV1.UpcastAndPrepare,
                        WorkflowName = "order-flow",
                        WorkflowVersion = 1,
                        TargetSchemaVersion = 2,
                        CurrentNode = "step-1",
                        ExpectedRunRevision = 1,
                        CurrentState = new StateEnvelopeV1
                        {
                            SchemaId = "orders.state",
                            SchemaVersion = 1,
                            Digest = ServerStepStore.ComputePrefixedSha256(v1State),
                            Encoding = "inline",
                            MaxInlineBytes = 262_144,
                            Payload = v1State,
                        },
                        Arguments = [],
                        EvaluatedAtUtc = nowIso,
                    },
                    new BindingEvaluateItemV1
                    {
                        ItemId = "item-local-cancel",
                        EvaluateKind = BindingEvaluateKindV1.StandaloneSubmission,
                        BindingId = "orders.local-timeout",
                        Arguments = [new { tier = "silver" }],
                        EvaluatedAtUtc = nowIso,
                    },
                    new BindingEvaluateItemV1
                    {
                        ItemId = "item-standalone-ok",
                        EvaluateKind = BindingEvaluateKindV1.StandaloneSubmission,
                        BindingId = "orders.tier-key",
                        Arguments = [new { tier = "platinum" }],
                        EvaluatedAtUtc = nowIso,
                    },
                ],
            }));

        await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchResponseV1>(
            await resp.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(batch.Results.Count).IsEqualTo(3);

        var upcastRes = batch.Results.Single(r => r.ItemId == "item-upcast-v2");
        await Assert.That(upcastRes.Succeeded).IsTrue();
        await Assert.That((upcastRes.Continuation ?? throw new InvalidOperationException("Expected non-null value.")).NextState.SchemaVersion).IsEqualTo(2);
        await Assert.That(observedAdjustedTargetVersion).IsEqualTo(2);
        JsonElement upcastPayload = upcastRes.Continuation.NextState.Payload is JsonElement upEl
            ? upEl
            : JsonSerializer.SerializeToElement(upcastRes.Continuation.NextState.Payload, WireOptions);
        await Assert.That(upcastPayload.TryGetProperty("taxVerified", out _)).IsFalse();

        var cancelRes = batch.Results.Single(r => r.ItemId == "item-local-cancel");
        await Assert.That(cancelRes.Succeeded).IsFalse();
        await Assert.That(cancelRes.ErrorCode).IsEqualTo(nameof(TaskCanceledException));

        var standaloneRes = batch.Results.Single(r => r.ItemId == "item-standalone-ok");
        await Assert.That(standaloneRes.Succeeded).IsTrue();
        await Assert.That(standaloneRes.FairnessKey).IsEqualTo("tier:platinum");
    }

    [Test]
    public async Task SubPathCallbackPrefixValidatesStoredMemoSchemaAndWorkerSelfRegistersOnStartup()
    {
        string? observedMemoPath = null;
        await using var fakeServer = await StartRawHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/edge/custom/v1/memos:write", async (HttpContext http) =>
            {
                observedMemoPath = http.Request.Path.Value;
                using var doc = await JsonDocument.ParseAsync(http.Request.Body, cancellationToken: http.RequestAborted);
                _ = doc;
                await http.Response.WriteAsJsonAsync(new
                {
                    applied = true,
                    value = new { amount = 77 },
                    schemaId = "orders.v1-stored",
                });
            });
        });

        using var callbackClient = CreateHttp2Client(new Uri(fakeServer.BaseUri, "/edge"));
        var memoizer = new RemoteAttemptStepMemoizer(
            tenant: "tenant-subpath",
            effectScope: "scope-subpath",
            leaseToken: "token-1",
            memoSnapshot: null,
            serverClient: callbackClient,
            serverBaseUri: new Uri(fakeServer.BaseUri, "/edge"),
            serverApiPrefix: "custom/v1");

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            _ = await memoizer.StoreIfAbsentAsync(
                new RemoteAttemptStepKey
                {
                    Tenant = "tenant-subpath",
                    EffectScope = "scope-subpath",
                    StepKey = "step-conflict",
                },
                JsonSerializer.SerializeToElement(new { amount = 88 }, WireOptions),
                schemaId: "orders.v2-expected");
        });
        await Assert.That(observedMemoPath).IsEqualTo("/edge/custom/v1/memos:write");

        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await CreatePrivateDatabaseAsync(baseConn);
        await using var serverApp = await StartServerHostAsync(db.ConnectionString);

        var workerBuilder = WebApplication.CreateSlimBuilder();
        workerBuilder.Logging.ClearProviders();
        workerBuilder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        string portableJson = BuildMinimalPortableServiceJson();
        workerBuilder.Services.AddBifrostHandlerSdk(
            opts =>
            {
                opts.DeploymentName = "dep-self-reg-1";
                opts.ServerBaseUri = serverApp.BaseUri;
                opts.RegistrationTenant = "tenant-self-reg";
                opts.AutoRegisterDeployment = true;
            },
            registry => registry.AddPortableServiceJson(portableJson));

        var workerApp = workerBuilder.Build();
        workerApp.MapBifrostHandlerSdk();

        await using var probeListener = await StartSdkWorkerAsync(
            opts => opts.DeploymentName = "self-reg-target",
            registry => registry.AddPortableServiceJson(portableJson));
        workerApp.Services.GetRequiredService<BifrostHandlerSdkOptions>().AdvertiseBaseUri = probeListener.BaseUri;

        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(workerApp);
        try
        {
            var registry = serverApp.App.Services.GetRequiredService<ServerDeploymentRegistry>();
            ServerDeploymentStatus? registered = null;
            for (int i = 0; i < 60; i++)
            {
                registered = await registry.GetDeploymentStatusAsync("tenant-self-reg", "dep-self-reg-1");
                if (registered is not null)
                {
                    break;
                }

                await Task.Delay(50);
            }

            await Assert.That(registered).IsNotNull();
            await Assert.That(registered!.BaseUri).IsEqualTo(probeListener.BaseUri);
        }
        finally
        {
            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(workerApp);
            await workerApp.DisposeAsync();
        }
    }

    private static string BuildMinimalPortableServiceJson() =>
        (ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "self-reg-svc",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("self-reg-flow", 1),
                    "orders.state",
                    "step-1",
                    [
                        new NodeDefinition(
                            "step-1",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "done")],
                            Function: new BindingReference("orders.fn", ["orders.state"], "orders.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        }).Service ?? throw new InvalidOperationException("Expected compiled service.")).PortableJson;

    private static StepExecuteRequestV1 BuildStepExecuteRequest(string jobName, SampleInput input) =>
        new()
        {
            ProtocolVersion = "1.0",
            Tenant = "tenant-sdk",
            InvocationId = Guid.CreateVersion7().ToString("N"),
            WorkId = Guid.CreateVersion7().ToString("D"),
            Attempt = 1,
            Generation = 1,
            LeaseToken = "token-test",
            JobName = jobName,
            JobVersion = 1,
            OperationKey = "op-" + Guid.NewGuid().ToString("N"),
            EffectScope = "effect-scope-1",
            Input = JsonSerializer.SerializeToElement(input, WireOptions),
            DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
        };

    private static ByteArrayContent JsonContent<T>(T value)
    {
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(value, WireOptions);
        var content = new ByteArrayContent(bytes);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return content;
    }

    private static HttpClient CreateHttp2Client(Uri baseUri) =>
        new(new SocketsHttpHandler { EnableMultipleHttp2Connections = true }, disposeHandler: true)
        {
            BaseAddress = baseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };

    private static async Task<RunningApp> StartRawHttp2AppAsync(Action<WebApplication> mapEndpoints)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        var app = builder.Build();
        mapEndpoints(app);
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task<RunningApp> StartSdkWorkerAsync(
        Action<BifrostHandlerSdkOptions> configureOptions,
        Action<BifrostHandlerRegistry> configureHandlers)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostHandlerSdk(configureOptions, configureHandlers);
        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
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
        });
        var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task<PrivateDb> CreatePrivateDatabaseAsync(string baseConn)
    {
        string dbName = $"bifrost_sdk_rem_{Guid.NewGuid():N}";
        await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConn))
        {
            var conn = connScope.Connection;
            await using var cmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), conn);
            await cmd.ExecuteNonQueryAsync();
        }

        var csb = new NpgsqlConnectionStringBuilder(baseConn) { Database = dbName };
        return new PrivateDb(baseConn, dbName, csb.ConnectionString);
    }

    private sealed record SampleInput(int Amount);

    private sealed record SampleOutput(int Total);

    private sealed class StateV1ToV2Upcaster : IWorkflowStateUpcaster
    {
        public string SchemaId => "orders.state";

        public int FromVersion => 1;

        public int ToVersion => 2;

        public JsonElement Upcast(JsonElement priorState) =>
            JsonSerializer.SerializeToElement(
                new { amountCents = priorState.GetProperty("amountCents").GetInt32(), currency = "USD" },
                WireOptions);
    }

    private sealed class StateV2ToV3Upcaster : IWorkflowStateUpcaster
    {
        public string SchemaId => "orders.state";

        public int FromVersion => 2;

        public int ToVersion => 3;

        public JsonElement Upcast(JsonElement priorState) =>
            JsonSerializer.SerializeToElement(
                new
                {
                    amountCents = priorState.GetProperty("amountCents").GetInt32(),
                    currency = priorState.GetProperty("currency").GetString(),
                    taxVerified = true,
                },
                WireOptions);
    }

    private sealed record RunningApp(WebApplication App, Uri BaseUri) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(this.App);
            await this.App.DisposeAsync();
        }
    }

    private sealed class PrivateDb(string adminConn, string dbName, string connectionString) : IAsyncDisposable
    {
        public string ConnectionString => connectionString;

        public async ValueTask DisposeAsync()
        {
            WorkflowConnectionScope.ClearPool(connectionString);

            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminConn);
            var conn = connScope.Connection;
            await using var cmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(dbName)} WITH (FORCE)", conn);
            await cmd.ExecuteNonQueryAsync();
        }
    }
}
