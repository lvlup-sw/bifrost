// =============================================================================
// <copyright file="ServerWorkflowCompactionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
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

/// <summary>
/// The compact workflow write path: step intents store a pointer to their checkpoint, the run row holds no state
/// while a checkpoint holds it, and a non-terminal step update of the run row is HOT.
/// </summary>
public sealed class ServerWorkflowCompactionTests
{
    private const string DeploymentId = "compact-v1";

    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
    };

    [Test]
    public async Task ThreeStepRun_StoresPointerPayloads_SnapshotsKeepCheckpointedState()
    {
        if (GetBaseConnectionString() is not { } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        var gate = new StepGate("run-1", "step2");
        await using var worker = await StartSdkWorkerAsync(gate, poolWindow: 8);
        await using var server = await StartServerAsync(db.ConnectionString, poolCapacity: 8);
        using var http = CreateHttp2Client(server.BaseUri);
        await RegisterDeploymentAsync(http, worker.BaseUri);

        await StartRunAsync(http, "run-1");
        await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(20));

        var midRun = await QueryAsync(http, "run-1");
        await Assert.That(midRun.Status).IsEqualTo(ServerWorkflowRunStatus.Running);
        await Assert.That(midRun.Revision).IsEqualTo(2);
        await Assert.That(CompletedSteps(midRun.State)).IsEqualTo(1);

        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await Assert.That(await ScalarAsync<bool>(conn, "SELECT state_envelope IS NULL FROM bifrost_server.workflow_run WHERE scope = 'run-1'")).IsTrue();
            await Assert.That(await ScalarAsync<long>(conn, "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'bifrost_server' AND table_name = 'workflow_run' AND column_name = 'loop_iterations'")).IsEqualTo(0L);
        }

        gate.Release.TrySetResult();
        var settled = await AttachAsync(http, "run-1");
        await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(settled.Revision).IsEqualTo(4);
        await Assert.That(CompletedSteps(settled.State)).IsEqualTo(3);

        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            var payloads = new List<string>();
            await using (var cmd = new NpgsqlCommand("SELECT payload FROM bifrost_allocation.intent WHERE scope = 'wf:three-steps@1:run-1' ORDER BY admitted_at", conn))
            await using (var reader = await cmd.ExecuteReaderAsync())
            {
                while (await reader.ReadAsync())
                {
                    payloads.Add(reader.GetString(0));
                }
            }

            await Assert.That(payloads.Count).IsEqualTo(3);
            foreach (string payload in payloads)
            {
                using var doc = JsonDocument.Parse(payload);
                await Assert.That(doc.RootElement.TryGetProperty("checkpointRevision", out _)).IsTrue();
                await Assert.That(doc.RootElement.TryGetProperty("continuationContext", out _)).IsFalse();
                await Assert.That(doc.RootElement.TryGetProperty("input", out _)).IsFalse();
                await Assert.That(payload.Contains("currentState", StringComparison.Ordinal)).IsFalse();
            }

            await Assert.That(await ScalarAsync<bool>(conn, "SELECT state_envelope IS NOT NULL FROM bifrost_server.workflow_run WHERE scope = 'run-1'")).IsTrue();
            await Assert.That(await WaitForHotUpdatesAsync(conn)).IsGreaterThan(0L);
        }
    }

    [Test]
    public async Task StoredStepPayload_RebuildsFromCheckpoint_StaleGenerationReturnsNull()
    {
        if (GetBaseConnectionString() is not { } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var worker = await StartSdkWorkerAsync(new StepGate(string.Empty, string.Empty), poolWindow: 8);
        await using var server = await StartServerAsync(db.ConnectionString, poolCapacity: 8);
        using var http = CreateHttp2Client(server.BaseUri);
        await RegisterDeploymentAsync(http, worker.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await StartRunAsync(http, "rebuilt");
        await Assert.That((await AttachAsync(http, "rebuilt")).Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);

        await using var conn = new NpgsqlConnection(db.ConnectionString);
        await conn.OpenAsync();
        string storedText = await ScalarAsync<string>(conn, "SELECT payload FROM bifrost_allocation.intent WHERE scope = 'wf:three-steps@1:rebuilt' AND operation_key = 'step-2'");
        var stored = JsonSerializer.Deserialize<ServerWorkflowRuntime.DispatchedGrantPayload>(storedText, WireOptions)!;
        await Assert.That(stored.CheckpointRevision).IsEqualTo(2);
        await Assert.That(stored.ContinuationContext).IsNull();

        var rebuilt = await runtime.HydrateStoredStepPayloadAsync("tenant-compact", stored, CancellationToken.None);
        await Assert.That(rebuilt).IsNotNull();
        await Assert.That(rebuilt!.CheckpointRevision).IsNull();
        await Assert.That(rebuilt.ContinuationContext!.CurrentNode).IsEqualTo("step2");
        await Assert.That(rebuilt.ContinuationContext.ExpectedRunRevision).IsEqualTo(2);
        await Assert.That(rebuilt.ContinuationContext.Scope).IsEqualTo("rebuilt");
        await Assert.That(CompletedSteps(rebuilt.ContinuationContext.CurrentState)).IsEqualTo(1);
        await Assert.That(rebuilt.Input.GetProperty("Ordinal").GetInt32()).IsEqualTo(2);
        await Assert.That(rebuilt.EffectScope).IsEqualTo(stored.EffectScope);

        await using (var cmd = new NpgsqlCommand("UPDATE bifrost_server.workflow_checkpoint SET generation = 99 WHERE scope = 'rebuilt' AND revision = 2", conn))
        {
            await Assert.That(await cmd.ExecuteNonQueryAsync()).IsEqualTo(1);
        }

        await Assert.That(await runtime.HydrateStoredStepPayloadAsync("tenant-compact", stored, CancellationToken.None)).IsNull();

        await using (var cmd = new NpgsqlCommand("DELETE FROM bifrost_server.workflow_checkpoint WHERE scope = 'rebuilt' AND revision = 2", conn))
        {
            await cmd.ExecuteNonQueryAsync();
        }

        await Assert.That(await runtime.HydrateStoredStepPayloadAsync("tenant-compact", stored, CancellationToken.None)).IsNull();
    }

    private static int CompletedSteps(StateEnvelopeV1 state) =>
        state.Payload is JsonElement element ? element.GetProperty("CompletedSteps").GetInt32() : -1;

    private static async Task<long> WaitForHotUpdatesAsync(NpgsqlConnection conn)
    {
        long hot = 0;
        for (int i = 0; i < 100 && hot == 0; i++)
        {
            hot = await ScalarAsync<long>(conn, "SELECT n_tup_hot_upd FROM pg_stat_user_tables WHERE schemaname = 'bifrost_server' AND relname = 'workflow_run'");
            if (hot == 0)
            {
                await Task.Delay(100);
            }
        }

        return hot;
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection conn, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        return (T)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task StartRunAsync(HttpClient http, string scope)
    {
        var request = new ServerWorkflowStartRequest
        {
            WorkflowName = "three-steps",
            WorkflowVersion = 1,
            Scope = scope,
            DeploymentId = DeploymentId,
            InitialState = MakeStateEnvelope(new FlowState(0)),
        };
        using var resp = await http.PostAsync("/bifrost/v1/workflows:start", JsonContent(request));
        await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.Created);
    }

    private static async Task<ServerWorkflowSnapshot> QueryAsync(HttpClient http, string scope)
    {
        using var resp = await http.GetAsync($"/bifrost/v1/workflows/three-steps/1:query?scope={scope}");
        await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        return (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(await resp.Content.ReadAsStreamAsync(), WireOptions))!;
    }

    private static async Task<ServerWorkflowSnapshot> AttachAsync(HttpClient http, string scope)
    {
        using var resp = await http.GetAsync($"/bifrost/v1/workflows/three-steps/1:attach?scope={scope}");
        await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        return (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(await resp.Content.ReadAsStreamAsync(), WireOptions))!;
    }

    private static StateEnvelopeV1 MakeStateEnvelope(FlowState state)
    {
        JsonElement payload = JsonSerializer.SerializeToElement(state, WireOptions);
        return new()
        {
            SchemaId = "compact.state",
            SchemaVersion = 1,
            Digest = ServerStepStore.ComputePrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };
    }

    private static StagedDispatchIntentV1 Dispatch(int ordinal) => new()
    {
        JobName = "compact-step",
        JobVersion = 1,
        Request = new StepRequest(ordinal),
        RequestSchemaId = "compact.req",
        OperationKey = string.Create(CultureInfo.InvariantCulture, $"step-{ordinal}"),
        DeadlineUtc = DateTimeOffset.UtcNow.AddHours(1).ToString("O", CultureInfo.InvariantCulture),
    };

    private static async Task<WorkerApp> StartSdkWorkerAsync(StepGate gate, int poolWindow)
    {
        var seen = new ConcurrentDictionary<(string Scope, string Node), int>();
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));
        builder.Services.AddBifrostHandlerSdk(
            opts => opts.DeploymentName = "compact-worker",
            registry => registry
                .AddPortableServiceJson(BuildPortableServiceJson(poolWindow))
                .AddWorkflowEvaluator("three-steps", 1, "compact.state", 1, (item, _) => ValueTask.FromResult(
                    item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart
                        ? new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = 0,
                                NextState = item.CurrentState!,
                                NextNode = "step1",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = Dispatch(1),
                            },
                        }
                        : new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false }))
                .AddJobHandler<StepRequest, StepResult>("compact-step", 1, async (ctx, req, ct) =>
                {
                    var cont = ctx.ContinuationContext!;
                    seen[(cont.Scope, cont.CurrentNode)] = req.Ordinal;
                    if (cont.Scope == gate.Scope && cont.CurrentNode == gate.Node)
                    {
                        gate.Entered.TrySetResult();
                        await gate.Release.Task.WaitAsync(ct);
                    }

                    var current = JsonSerializer.Deserialize<FlowState>(((JsonElement)cont.CurrentState.Payload!).GetRawText(), WireOptions)!;
                    string? nextNode = cont.CurrentNode switch
                    {
                        "step1" => "step2",
                        "step2" => "step3",
                        _ => null,
                    };
                    ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = cont.ExpectedRunRevision,
                        NextState = MakeStateEnvelope(new FlowState(current.CompletedSteps + 1)),
                        NextNode = nextNode,
                        LoopIterations = cont.LoopIterations,
                        NextDispatch = nextNode switch
                        {
                            "step2" => Dispatch(2),
                            "step3" => Dispatch(3),
                            _ => null,
                        },
                    });
                    return new StepResult(req.Ordinal);
                }));
        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        await app.StartAsync();
        return new WorkerApp(app, new Uri(app.Urls.First()), seen);
    }

    private static async Task<RunningApp> StartServerAsync(string connectionString, int poolCapacity)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));
        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultPoolCapacity = poolCapacity;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
        });
        var app = builder.Build();
        app.MapBifrostServer();
        await app.StartAsync();
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task RegisterDeploymentAsync(HttpClient http, Uri workerBaseUri)
    {
        using var resp = await http.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest { DeploymentId = DeploymentId, BaseUri = workerBaseUri }));
        resp.EnsureSuccessStatusCode();
    }

    private static string BuildPortableServiceJson(int poolWindow) =>
        ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "compact-svc",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, poolWindow, poolWindow, 1, poolWindow)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("three-steps", 1),
                    "compact.state",
                    "step1",
                    [
                        new NodeDefinition("step1", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "step2")], Function: new BindingReference("compact.step1", ["compact.state"], "compact.state")),
                        new NodeDefinition("step2", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "step3")], Function: new BindingReference("compact.step2", ["compact.state"], "compact.state")),
                        new NodeDefinition("step3", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "done")], Function: new BindingReference("compact.step3", ["compact.state"], "compact.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        }).Service!.PortableJson;

    private static ByteArrayContent JsonContent<T>(T value)
    {
        var content = new ByteArrayContent(JsonSerializer.SerializeToUtf8Bytes(value, WireOptions));
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return content;
    }

    private static HttpClient CreateHttp2Client(Uri baseUri)
    {
        var client = new HttpClient(new SocketsHttpHandler { EnableMultipleHttp2Connections = true }, disposeHandler: true)
        {
            BaseAddress = baseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        client.DefaultRequestHeaders.Add("X-Bifrost-Tenant", "tenant-compact");
        return client;
    }

    private static string? GetBaseConnectionString() =>
        Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is { Length: > 0 } conn ? conn : null;

    private sealed record FlowState(int CompletedSteps);

    private sealed record StepRequest(int Ordinal);

    private sealed record StepResult(int Ordinal);

    private sealed class StepGate(string scope, string node)
    {
        public string Scope { get; } = scope;

        public string Node { get; } = node;

        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed record RunningApp(WebApplication App, Uri BaseUri) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await this.App.StopAsync();
            await this.App.DisposeAsync();
        }
    }

    private sealed record WorkerApp(WebApplication App, Uri BaseUri, ConcurrentDictionary<(string Scope, string Node), int> SeenInputs) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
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
            string dbName = $"bifrost_compact_{Guid.NewGuid():N}";
            await using (var conn = new NpgsqlConnection(baseConnectionString))
            {
                await conn.OpenAsync();
                await using var cmd = new NpgsqlCommand($"CREATE DATABASE \"{dbName}\"", conn);
                await cmd.ExecuteNonQueryAsync();
            }

            var builder = new NpgsqlConnectionStringBuilder(baseConnectionString) { Database = dbName };
            return new PrivateDatabase(baseConnectionString, dbName, builder.ConnectionString);
        }

        public async ValueTask DisposeAsync()
        {
            using (var pooled = new NpgsqlConnection(this.ConnectionString))
            {
                NpgsqlConnection.ClearPool(pooled);
            }

            await using var conn = new NpgsqlConnection(this.adminConnectionString);
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{this.dbName}\" WITH (FORCE)", conn);
            await cmd.ExecuteNonQueryAsync();
        }
    }
}
