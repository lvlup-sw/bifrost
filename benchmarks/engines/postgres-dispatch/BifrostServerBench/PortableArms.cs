// =============================================================================
// <copyright file="PortableArms.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Hosting;
using Bifrost.Postgres;
using Bifrost.Server;
using Bifrost.Server.Sdk;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using PostgresDispatchBench;

namespace BifrostServerBench;

/// <summary>
/// The portable arms of the harness (DR-12, DR-13, task 5.14). Each arm publishes one format 4 program through the
/// publication routes, serves its jobs from a worker, and times the runs from the first start to the last durable
/// success. The arms are <c>localjobs</c> (in-process, with no HTTP hop), <c>portable</c> (three dispatches), <c>approval</c> (a dispatch, an approval, a dispatch),
/// <c>signal</c> (a dispatch, a signal wait, a dispatch), <c>crosspool</c> (a dispatch in the default pool and one in the
/// pool <c>alt</c>), <c>tsworker</c> (the program of <c>portable</c> with its jobs on a worker of the TypeScript SDK) and
/// <c>signednode</c> and <c>fetchworker</c> (typed handlers over signed HTTP/2 and private Fetch respectively), and
/// <c>mtls</c> (the program of <c>portable</c> with a client certificate in both directions). The first run of each arm
/// is a warm-up, and the CSV has the columns of the other server arms.
/// </summary>
internal static partial class Program
{
    private const string PortableHeader =
        "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,wal_syncs_per_job,store_cpu_ms_per_job,worker_cpu_ms_per_job,completed_workflows";

    private const string PortableSchemaId = "bench.v1";
    private const string PortableShape =
        """{"closed":true,"properties":{"count":{"maximum":9007199254740991,"minimum":0,"type":"integer"},"tags":{"items":{"maximum":100,"minimum":0,"type":"integer"},"maxItems":4,"type":"array"}},"required":["count","tags"],"type":"object"}""";

    internal const string PortableAuthScheme = "bench-bearer";
    private const string PortableProgramPolicy = "bench-programs";
    private const string PortableApproveGrant = "bench.approve";
    private const int PortableWarmupRuns = 32;
    private const int PortablePoolCapacity = 64;

    private static readonly string[] PortableArmNames = ["portable", "approval", "signal", "crosspool", "tsworker", "mtls"];

    // The placement experiment has its own matched runner. Keep portable-all's published cohort stable.
    private static readonly string[] PlacementArmNames = ["localjobs", "signednode", "fetchworker"];

    private static readonly string PortableShapeDigest = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(PortableShape)));

    private static bool IsPortableArm(string mode) =>
        PortableArmNames.Contains(mode, StringComparer.OrdinalIgnoreCase) ||
        PlacementArmNames.Contains(mode, StringComparer.OrdinalIgnoreCase);

    // Prepare both new warm arms outside the timed window.
    private static async Task<string> RunPortableCellAsync(string host, string monitorConn, string arm, int runs)
    {
        int seq = Interlocked.Increment(ref databaseSequence);
        string dbName = string.Create(CultureInfo.InvariantCulture, $"bsrv_{arm}_{runs}_{seq}");
        await RecreateDatabaseAsync(monitorConn, dbName);
        try
        {
            string serverConn = $"{host};Database={dbName};Application Name=bifrost-server";
            string harnessConn = $"{host};Database={dbName};Application Name={HarnessTag};Pooling=false";
            string workflow = arm switch
            {
                "approval" => "bench-approval",
                "signal" => "bench-signal",
                "crosspool" => "bench-cross",
                _ => "bench-portable",
            };
            bool mutual = arm == "mtls";
            using var workerCertificate = mutual ? CreateLoopbackCertificate("CN=localhost") : null;
            using var serverCertificate = mutual ? CreateLoopbackCertificate("CN=bifrost-server-client") : null;

            if (Environment.GetEnvironmentVariable("BIFROST_BENCH_WARM_MODE") is "resident" or "on-demand")
            {
                await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(harnessConn);
                await ServerWorkflowRuntime.InitializeStorageAsync(source);
            }

            var setup = Stopwatch.StartNew();
            await using var csharpWorker = arm is "tsworker" or "signednode" or "fetchworker"
                ? null
                : await StartPortableWorkerAsync(workerCertificate, serverCertificate);
            await using var fetchWorker = arm == "fetchworker" ? await NodeWorker.StartAsync(null, arm) : null;
            await using var server = await StartPortableServerAsync(serverConn, csharpWorker?.BaseUri ?? fetchWorker?.Url, workerCertificate, serverCertificate, arm);
            await using var nodeWorker = arm is "tsworker" or "signednode" ? await NodeWorker.StartAsync(server.BaseUri, arm) : null;
            var child = fetchWorker ?? nodeWorker;
            Uri workerUri = csharpWorker?.BaseUri ?? child?.Url
                ?? throw new InvalidOperationException($"No worker for arm '{arm}'.");

            var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
            var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            await registry.RegisterDeploymentAsync(BenchTenant, new ServerRegisterDeploymentRequest { DeploymentId = "bench-portable-worker", BaseUri = workerUri });
            if (arm == "localjobs")
            {
                server.App.Services.GetRequiredService<HttpStepExecutor>().InProcessHandler = ExecutePortableLocalJob;
            }

            await PublishPortableProgramAsync(server.BaseUri);
            await ApplyWhatIfAsync(harnessConn);

            setup.Stop();
            await DrivePortableRunsAsync(runtime, harnessConn, workflow, arm, "warm", PortableWarmupRuns, PortableWarmupRuns);
            await VacuumAnalyzeAsync(harnessConn);
            await Task.Delay(TimeSpan.FromMilliseconds(1200));
            await CheckpointAndResetCountersAsync(monitorConn);
            var before = await ReadCountersAsync(monitorConn, dbName);
            var walStart = await BenchWal.PositionAsync(harnessConn);
            var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

            long childBefore = child?.CpuNs ?? 0;
            long startTick = Stopwatch.GetTimestamp();
            await DrivePortableRunsAsync(runtime, harnessConn, workflow, arm, "run", runs, PortableWarmupRuns + runs);
            double seconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
            long childAfter = child?.CpuNs ?? 0;
            var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
            var walEnd = await BenchWal.PositionAsync(harnessConn);

            await Task.Delay(TimeSpan.FromMilliseconds(300));
            var after = await ReadCountersAsync(monitorConn, dbName);
            long completed = await CountPortableRunsAsync(harnessConn, "Succeeded");
            long unsettled = await CountPortableRunsAsync(harnessConn, null) - completed;
            if (unsettled != 0)
            {
                throw new InvalidOperationException($"{unsettled} runs of the arm {arm} did not succeed.");
            }

            if (server.App.Services.GetService<IWorkflowHostController>() is WarmController { Requested: true })
            {
                throw new InvalidOperationException("Host became idle. Exclude this trial.");
            }

            if (Environment.GetEnvironmentVariable("BIFROST_BENCH_PLACEMENT") == "1")
            {
                using var self = Process.GetCurrentProcess();
                var metrics = new
                {
                    setupMs = setup.Elapsed.TotalMilliseconds,
                    hostPeak = self.PeakWorkingSet64,
                    childPeak = child?.PeakBytes ?? 0,
                    childCpuMs = (childAfter - childBefore) / 1e6,
                    bundleBytes = child?.BundleBytes,
                };
                await Console.Error.WriteLineAsync("PLACEMENT " + JsonSerializer.Serialize(metrics, WireOptions));
            }

            await BenchWal.ReportAsync(harnessConn, walStart, walEnd, runs, after.WalBytes - before.WalBytes);
            double n = runs;
            string name = "Bifrost-server-" + arm;
            return string.Create(
                CultureInfo.InvariantCulture,
                $"bifrost-server-{arm},{name},{runs},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1}," +
                $"{Math.Max(0, after.Commits - before.Commits) / n:F4},{Math.Max(0, after.Statements - before.Statements) / n:F3},{Math.Max(0, after.WalBytes - before.WalBytes) / n:F1}," +
                $"{Math.Max(0.0, after.DbMs - before.DbMs) / n:F3},{Math.Max(0, after.WalSyncs - before.WalSyncs) / n:F4}," +
                $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, runs)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, runs)},{completed - PortableWarmupRuns}");
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropCellDatabaseAsync(monitorConn, dbName);
        }
    }

    private static (JsonElement Result, SpeculativeContinuationV1? Continuation) ExecutePortableLocalJob(
        Bifrost.Durable.Workflow.StepExecutionRequest request,
        StepContinuationContextV1? continuation,
        JsonElement? input)
    {
        int count = (input ?? throw new InvalidOperationException("Missing job input.")).GetProperty("count").GetInt32();
        return (PortableResult(request.Executable.Job.Name == "add" ? count + 1 : count * 2), null);
    }

    /// <summary>Starts <paramref name="count"/> runs, does what the arm asks of the client, and waits until <paramref name="expectedTotal"/> runs have succeeded.</summary>
    /// <remarks>The server refuses a signal while another transaction holds the run, so the client sends it again.</remarks>
    private static async Task DrivePortableRunsAsync(
        ServerWorkflowRuntime runtime, string harnessConn, string workflow, string arm, string prefix, int count, int expectedTotal)
    {
        var cursor = new System.Runtime.CompilerServices.StrongBox<int>(-1);
        await Task.WhenAll(Enumerable.Range(0, WorkflowProducers)
            .Select(_ => Task.Run(() => DrivePortableProducerAsync(runtime, workflow, arm, prefix, count, cursor))));

        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
        Task settled = WaitWorkflowsSucceededAsync(harnessConn, expectedTotal, timeout.Token);
        if (arm == "approval")
        {
            await DecidePortableApprovalsAsync(runtime, harnessConn, prefix, count, settled, timeout.Token);
        }

        await settled;
    }

    private static async Task DrivePortableProducerAsync(
        ServerWorkflowRuntime runtime,
        string workflow,
        string arm,
        string prefix,
        int count,
        System.Runtime.CompilerServices.StrongBox<int> cursor)
    {
        for (int i = Interlocked.Increment(ref cursor.Value); i < count; i = Interlocked.Increment(ref cursor.Value))
        {
            string scope = string.Create(CultureInfo.InvariantCulture, $"{prefix}-{i}");
            await runtime.StartWorkflowAsync(BenchTenant, new ServerWorkflowStartRequest
            {
                WorkflowName = workflow,
                WorkflowVersion = 1,
                Scope = scope,
                InitialState = PortableState(0),
            });
            if (arm == "signal")
            {
                await SendPortableGoSignalWithRetryAsync(runtime, workflow, scope);
            }
        }
    }

    private static async Task SendPortableGoSignalWithRetryAsync(ServerWorkflowRuntime runtime, string workflow, string scope)
    {
        var request = new ServerWorkflowSignalRequest
        {
            SignalName = "go",
            DeduplicationId = "go-" + scope,
            Payload = new { count = 1, tags = Array.Empty<int>() },
        };
        while (true)
        {
            try
            {
                await runtime.SignalWorkflowAsync(BenchTenant, workflow, 1, scope, request);
                return;
            }
            catch (InvalidOperationException refused) when (refused.Message.Contains(SuiteClient.Busy, StringComparison.Ordinal))
            {
                await Task.Delay(10);
            }
        }
    }

    /// <summary>Decides the pending approvals of the runs with the prefix, in batches, until each run has had one decision or all runs have settled.</summary>
    private static async Task DecidePortableApprovalsAsync(
        ServerWorkflowRuntime runtime, string harnessConn, string prefix, int count, Task settled, CancellationToken cancellationToken)
    {
        var grants = new HashSet<string>(StringComparer.Ordinal) { PortableApproveGrant };
        int decided = 0;
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn, cancellationToken);
        var connection = connectionScope.Connection;
        while (decided < count && !settled.IsCompleted)
        {
            List<Guid> pending = await ReadPendingPortableApprovalsAsync(connection, prefix, cancellationToken);
            if (pending.Count == 0)
            {
                await Task.Delay(5, cancellationToken);
                continue;
            }

            await Parallel.ForEachAsync(
                pending,
                new ParallelOptions { MaxDegreeOfParallelism = WorkflowProducers, CancellationToken = cancellationToken },
                async (approval, token) => _ = await runtime.DecideTenantApprovalAsync(BenchTenant, approval, approval, "bench-approver", approved: true, grants, token));
            decided += pending.Count;
        }
    }

    private static async Task<List<Guid>> ReadPendingPortableApprovalsAsync(
        NpgsqlConnection connection,
        string prefix,
        CancellationToken cancellationToken)
    {
        var pending = new List<Guid>();
        await using var read = new NpgsqlCommand(
            CommentPrefix + "SELECT approval_id FROM bifrost_server.workflow_approval WHERE tenant = $1 AND status = 'Pending' AND scope LIKE $2 LIMIT 256",
            connection);
        Bifrost.Postgres.PgParamBuilder.For(read.Parameters)
            .Text(BenchTenant)
            .Text(prefix + "-%");
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            pending.Add(reader.GetGuid(0));
        }

        return pending;
    }

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "CommentPrefix is a compile-time constant.")]
    private static async Task<long> CountPortableRunsAsync(string harnessConn, string? status)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE $1::text IS NULL OR status = $1", conn);
        Bifrost.Postgres.PgParamBuilder.For(cmd.Parameters).Text(status);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
    }

    private static StateEnvelopeV1 PortableState(int count)
    {
        JsonElement payload = JsonSerializer.SerializeToElement(new { count, tags = Array.Empty<int>() }, WireOptions);
        return new()
        {
            SchemaId = PortableSchemaId,
            SchemaVersion = 1,
            Digest = Bifrost.Server.ServerStepStore.ComputePrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };
    }

    private static HandlerJobContractV1 PortableContract(string job) => new()
    {
        JobName = job,
        JobVersion = 1,
        RequestSchemaId = PortableSchemaId,
        RequestSchemaDigest = PortableShapeDigest,
        ResultSchemaId = PortableSchemaId,
        ResultSchemaDigest = PortableShapeDigest,
    };

    private static async Task<RunningApp> StartPortableWorkerAsync(X509Certificate2? tlsCertificate, X509Certificate2? serverClientCertificate)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Limits.Http2.MaxStreamsPerConnection = 128;
            kestrel.Listen(IPAddress.Loopback, 0, listen =>
            {
                listen.Protocols = HttpProtocols.Http2;
                if (tlsCertificate is null)
                {
                    return;
                }

                string thumbprint = (serverClientCertificate ?? throw new InvalidOperationException("Missing server client certificate.")).Thumbprint;
                listen.UseHttps(new HttpsConnectionAdapterOptions
                {
                    ServerCertificate = tlsCertificate,
                    ClientCertificateMode = ClientCertificateMode.RequireCertificate,
                    ClientCertificateValidation = (certificate, _, _) => string.Equals(certificate.Thumbprint, thumbprint, StringComparison.OrdinalIgnoreCase),
                });
            });
        });
        builder.Services.AddBifrostHandlerSdk(
            sdk =>
            {
                sdk.DeploymentName = "bench-portable-worker";
                if (serverClientCertificate is null)
                {
                    return;
                }

                sdk.RequireClientCertificate = true;
                sdk.AllowedClientCertificateThumbprints.Add(serverClientCertificate.Thumbprint);
            },
            registry => registry
                .AddJobContract(PortableContract("add"))
                .AddJobContract(PortableContract("twice"))
                .AddRawJobHandler("add", 1, static (_, input, _) => ValueTask.FromResult(PortableResult(input.GetProperty("count").GetInt32() + 1)), PortableSchemaId, PortableSchemaId)
                .AddRawJobHandler("twice", 1, static (_, input, _) => ValueTask.FromResult(PortableResult(input.GetProperty("count").GetInt32() * 2)), PortableSchemaId, PortableSchemaId));
        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        await app.StartAsync();
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static JsonElement PortableResult(int count) => JsonSerializer.SerializeToElement(new { count, tags = Array.Empty<int>() }, WireOptions);

    private static async Task<RunningApp> StartPortableServerAsync(
        string connectionString, Uri? workerOrigin, X509Certificate2? workerCertificate, X509Certificate2? serverClientCertificate, string arm)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Limits.Http2.MaxStreamsPerConnection = 128;
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services
            .AddAuthentication(PortableAuthScheme)
            .AddScheme<AuthenticationSchemeOptions, PortableBearerHandler>(PortableAuthScheme, static _ => { });
        builder.Services.AddAuthorization(static authorization =>
            authorization.AddPolicy(PortableProgramPolicy, static policy => policy.RequireClaim("grant", "programs.publish")));
        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.TenantClaimType = "bifrost:tenant";
            opts.ProgramAuthorizationPolicy = PortableProgramPolicy;
            opts.DefaultPoolCapacity = PortablePoolCapacity;
            opts.AddPool("alt", PortablePoolCapacity);
            if (arm is "fetchworker" or "signednode")
            {
                opts.HandlerTransportSigningKey = Enumerable.Repeat((byte)19, 32).ToArray();
                opts.HandlerTransportSigningKeyId = "bench";
            }

            if (arm == "fetchworker")
            {
                ArgumentNullException.ThrowIfNull(workerOrigin);
                opts.AllowedHandlerAddresses.Add(workerOrigin.GetLeftPart(UriPartial.Authority));
                opts.FetchHandler = new FetchHandlerBinding { Address = workerOrigin, Tenant = BenchTenant, DeploymentName = "bench-fetch", Jobs = [PortableContract("add"), PortableContract("twice")] };
            }

            if (workerCertificate is null || serverClientCertificate is null || workerOrigin is null)
            {
                return;
            }

            opts.AllowedHandlerAddresses.Add(workerOrigin.GetLeftPart(UriPartial.Authority));
            opts.HandlerClientCertificate = serverClientCertificate;
            opts.HandlerTrustedRootCertificates.Add(X509CertificateLoader.LoadCertificate(workerCertificate.RawData));
        });
        if (Environment.GetEnvironmentVariable("BIFROST_BENCH_WARM_MODE") == "on-demand")
        {
            builder.Services.AddBifrostOnDemandHosting<WarmController>();
        }

        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostServer();
        await app.StartAsync();
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    // A warm comparison is invalid if the host went idle during the cell.
    private sealed class WarmController : IWorkflowHostController
    {
        internal bool Requested { get; private set; }

        public ValueTask<string?> GetSuspensionTicketAsync(CancellationToken cancellationToken = default)
        {
            this.Requested = true;
            return ValueTask.FromResult<string?>(null);
        }

        public ValueTask<bool> TryCommitSuspensionAsync(string ticket, TimeSpan? wakeAfter, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("A warm trial cannot stop.");
    }

    private static async Task PublishPortableProgramAsync(Uri serverUri)
    {
        var compilation = ServiceCompiler.CompileJson(PortableProgramJson());
        var program = compilation.Service
            ?? throw new InvalidOperationException("The portable program did not compile: " + string.Join("; ", compilation.Diagnostics.Select(static d => $"{d.Code} {d.Path} {d.Message}")));
        using var http = CreateHttp2Client(serverUri);
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", $"{BenchTenant}|bench-publisher|programs.publish");
        using (var publish = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/programs:publish")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = JsonContent(new ProgramPublishRequestV1 { Format = 4, Digest = program.Digest, Document = program.PortableJson }),
        })
        {
            using var published = await http.SendAsync(publish);
            published.EnsureSuccessStatusCode();
        }

        using var activate = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/programs:activate")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = JsonContent(new ProgramActivateRequestV1 { ServiceSchema = "bench", ServiceKey = program.Graph.ServiceKey, Digest = program.Digest }),
        };
        using var activated = await http.SendAsync(activate);
        activated.EnsureSuccessStatusCode();
    }

    private static string PortableField(params string[] path) =>
        "{\"kind\":\"field\",\"input\":\"state\",\"path\":[" + string.Join(',', path.Select(static p => "\"" + p + "\"")) + "]}";

    private static string PortableSetCount(string value) =>
        "{\"kind\":\"update\",\"target\":" + PortableField() + ",\"set\":[{\"path\":[\"count\"],\"value\":" + value + "}]}";

    private static string PortableDispatch(string job, string key, string success, string failure) =>
        $$$$"""
        {"kind":"Dispatch","key":"{{{{key}}}}","dispatch":{"job":{"name":"{{{{job}}}}","version":1},"request":{{{{PortableField()}}}},
         "operation":{"kind":"text","parts":[{"kind":"literal","value":{"type":"string","value":"{{{{key}}}}-"}},{"kind":"unary","op":"integer-to-string","operand":{{{{PortableField("count")}}}}}]},
         "deadline":{"kind":"literal","value":{"type":"instant","value":"9000-01-01T00:00:00.000Z"}}},
         "routes":[{"kind":"Success","label":"success","target":"{{{{success}}}}","expression":{"kind":"field","input":"result","path":[]}},
                   {"kind":"Failure","label":"failure","target":"{{{{failure}}}}","expression":{{{{PortableSetCount("{\"kind\":\"literal\",\"value\":{\"type\":\"integer\",\"value\":0}}")}}}}},
                   {"kind":"Cancelled","label":"cancelled","target":"{{{{failure}}}}","expression":{{{{PortableField()}}}}},
                   {"kind":"Superseded","label":"superseded","target":"{{{{failure}}}}","expression":{{{{PortableField()}}}}},
                   {"kind":"ReviewRequired","label":"review","expression":{{{{PortableField()}}}}}]}
        """;

    private static string PortableProgramJson()
    {
        string portable = $$$$"""
            {"key":{"name":"bench-portable","version":1},"stateSchema":"{{{{PortableSchemaId}}}}","entry":"one","steps":[
             {{{{PortableDispatch("add", "one", "two", "finish")}}}},
             {{{{PortableDispatch("add", "two", "three", "finish")}}}},
             {{{{PortableDispatch("add", "three", "finish", "finish")}}}},
             {"kind":"End","key":"finish"}]}
            """;
        string approval = $$$$"""
            {"key":{"name":"bench-approval","version":1},"stateSchema":"{{{{PortableSchemaId}}}}","entry":"one","steps":[
             {{{{PortableDispatch("add", "one", "gate", "finish")}}}},
             {"kind":"Approval","key":"gate","approvalGrant":"{{{{PortableApproveGrant}}}}","routes":[
               {"kind":"Approved","label":"approved","target":"two"},{"kind":"Rejected","label":"rejected","target":"finish"}]},
             {{{{PortableDispatch("add", "two", "finish", "finish")}}}},
             {"kind":"End","key":"finish"}]}
            """;
        string signal = $$$$"""
            {"key":{"name":"bench-signal","version":1},"stateSchema":"{{{{PortableSchemaId}}}}","entry":"one","steps":[
             {{{{PortableDispatch("add", "one", "wait", "finish")}}}},
             {"kind":"Signal","key":"wait","timeout":"PT3600S","signal":{"signalName":"go","payloadSchema":"{{{{PortableSchemaId}}}}"},"routes":[
               {"kind":"TimedOut","label":"timed-out","target":"finish","expression":{{{{PortableField()}}}}},
               {"kind":"Signaled","label":"signaled","target":"two","expression":{{{{PortableSetCount("{\"kind\":\"binary\",\"op\":\"add\",\"left\":" + PortableField("count") + ",\"right\":{\"kind\":\"field\",\"input\":\"payload\",\"path\":[\"count\"]}}")}}}}}]},
             {{{{PortableDispatch("add", "two", "finish", "finish")}}}},
             {"kind":"End","key":"finish"}]}
            """;
        string cross = $$$$"""
            {"key":{"name":"bench-cross","version":1},"stateSchema":"{{{{PortableSchemaId}}}}","entry":"one","steps":[
             {{{{PortableDispatch("add", "one", "two", "finish")}}}},
             {{{{PortableDispatch("twice", "two", "finish", "finish")}}}},
             {"kind":"End","key":"finish"}]}
            """;
        return $$$$"""
            {"formatVersion":4,"serviceKey":"bench-portable-svc",
             "schemas":[{"id":"{{{{PortableSchemaId}}}}","digest":"{{{{PortableShapeDigest}}}}","shape":{{{{PortableShape}}}}}],
             "pools":[{"key":"main","ordering":"FirstInFirstOut","capacity":{{{{PortablePoolCapacity}}}},"perTenantConcurrency":{{{{PortablePoolCapacity}}}},"minimumCapacity":1,"maximumCapacity":{{{{PortablePoolCapacity}}}}},
                      {"key":"alt","ordering":"FirstInFirstOut","capacity":{{{{PortablePoolCapacity}}}},"perTenantConcurrency":{{{{PortablePoolCapacity}}}},"minimumCapacity":1,"maximumCapacity":{{{{PortablePoolCapacity}}}}}],
             "jobs":[{"key":{"name":"add","version":1},"pool":"main","inputSchema":"{{{{PortableSchemaId}}}}","resultSchema":"{{{{PortableSchemaId}}}}","recovery":"Idempotent","receiptRetention":"PT86400S","handler":"bench.add"},
                     {"key":{"name":"twice","version":1},"pool":"alt","inputSchema":"{{{{PortableSchemaId}}}}","resultSchema":"{{{{PortableSchemaId}}}}","recovery":"Idempotent","receiptRetention":"PT86400S","handler":"bench.twice"}],
             "workflows":[{{{{portable}}}},{{{{approval}}}},{{{{signal}}}},{{{{cross}}}}],
             "schedules":[],"requiredCapabilities":[],"roleContracts":[],"imports":[]}
            """;
    }

    /// <summary>A Node process that serves the jobs of the program from the TypeScript SDK, in <c>portable-arms.mjs</c>.</summary>
    private sealed class NodeWorker : IAsyncDisposable
    {
        private readonly Process process;

        private readonly int pid;

        private NodeWorker(Process process, Uri url, int pid, int? bundleBytes)
        {
            this.process = process;
            this.pid = pid;
            this.BundleBytes = bundleBytes;
            this.Url = url;
        }

        public Uri Url { get; }

        public int? BundleBytes { get; }

        public long CpuNs => Environment.GetEnvironmentVariable("BIFROST_BENCH_PLACEMENT") == "1" ? BenchCpu.ProcessCpuNs(this.pid) : 0;

        public long PeakBytes
        {
            get
            {
                using var child = Process.GetProcessById(this.pid);
                return child.PeakWorkingSet64;
            }
        }

        public static async Task<NodeWorker> StartAsync(Uri? serverUri, string arm)
        {
            string script = arm == "fetchworker" ? Path.Combine(Path.GetDirectoryName(FindScript())!, "fetch-arm.mjs") : FindScript();
            var start = new ProcessStartInfo(Environment.GetEnvironmentVariable("BIFROST_BENCH_NODE") ?? "node")
            {
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            };
            start.ArgumentList.Add(script);
            start.ArgumentList.Add(JsonSerializer.Serialize(new { serverUrl = serverUri?.ToString(), tenant = BenchTenant, signed = arm == "signednode", contracts = new[] { PortableContract("add"), PortableContract("twice") } }, WireOptions));
            var process = Process.Start(start) ?? throw new InvalidOperationException("Node did not start.");
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            string? line = await process.StandardOutput.ReadLineAsync(timeout.Token);
            if (line is null)
            {
                throw new InvalidOperationException("The TypeScript worker stopped before it listened: " + await process.StandardError.ReadToEndAsync(timeout.Token));
            }

            using var json = JsonDocument.Parse(line);
            process.ErrorDataReceived += static (_, e) =>
            {
                if (e.Data is not null)
                {
                    Console.Error.WriteLine(e.Data);
                }
            };
            process.BeginErrorReadLine();
            return new NodeWorker(
                process,
                new Uri(json.RootElement.GetProperty("url").GetString()!),
                json.RootElement.TryGetProperty("pid", out var child) ? child.GetInt32() : process.Id,
                json.RootElement.TryGetProperty("bytes", out var bytes) ? bytes.GetInt32() : null);
        }

        /// <summary>Finds <c>portable-arms.mjs</c> in the source tree above the binaries, or at the path in BIFROST_BENCH_ARMS_SCRIPT. The script imports the built SDK by a path in the tree.</summary>
        private static string FindScript()
        {
            if (Environment.GetEnvironmentVariable("BIFROST_BENCH_ARMS_SCRIPT") is { Length: > 0 } given)
            {
                return given;
            }

            var directory = new DirectoryInfo(AppContext.BaseDirectory);
            while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
            {
                directory = directory.Parent;
            }

            return Path.Combine(
                directory?.FullName ?? throw new InvalidOperationException("The repository root was not found. Set BIFROST_BENCH_ARMS_SCRIPT."),
                "benchmarks",
                "engines",
                "postgres-dispatch",
                "BifrostServerBench",
                "portable-arms.mjs");
        }

        public async ValueTask DisposeAsync()
        {
            this.process.StandardInput.Close();
            if (!this.process.WaitForExit(TimeSpan.FromSeconds(10)))
            {
                this.process.Kill(entireProcessTree: true);
            }

            await Task.CompletedTask;
            this.process.Dispose();
        }
    }

    private static X509Certificate2 CreateLoopbackCertificate(string subject) => X509CertificateLoader.LoadPkcs12(CreateLoopbackPkcs12(subject), password: null);

    /// <summary>A new certificate for the loopback address with its private key.</summary>
    internal static byte[] CreateLoopbackPkcs12(string subject)
    {
        using var rsa = RSA.Create(2048);
        var request = new CertificateRequest(subject, rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));
        request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment, false));
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension([new Oid("1.3.6.1.5.5.7.3.1"), new Oid("1.3.6.1.5.5.7.3.2")], false));
        var names = new SubjectAlternativeNameBuilder();
        names.AddIpAddress(IPAddress.Loopback);
        names.AddDnsName("localhost");
        request.CertificateExtensions.Add(names.Build());
        var now = DateTimeOffset.UtcNow;
        using var ephemeral = request.CreateSelfSigned(now.AddMinutes(-5), now.AddHours(2));
        return ephemeral.Export(X509ContentType.Pfx);
    }

    /// <summary>Reads a bearer token <c>tenant|actor|grants</c>. The harness runs on loopback with no real identity provider.</summary>
    internal sealed class PortableBearerHandler(
        IOptionsMonitor<AuthenticationSchemeOptions> options,
        ILoggerFactory logger,
        UrlEncoder encoder) : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            string raw = this.Request.Headers.Authorization.ToString();
            if (!raw.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase))
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            string[] parts = raw["Bearer ".Length..].Trim().Split('|');
            if (parts.Length != 3)
            {
                return Task.FromResult(AuthenticateResult.Fail("Malformed bearer token."));
            }

            var claims = new List<Claim> { new(ClaimTypes.NameIdentifier, parts[1]), new(ClaimTypes.Name, parts[1]), new("bifrost:tenant", parts[0]) };
            claims.AddRange(parts[2].Split(',', StringSplitOptions.RemoveEmptyEntries).Select(static grant => new Claim("grant", grant)));
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(new ClaimsIdentity(claims, PortableAuthScheme)), PortableAuthScheme)));
        }
    }
}
