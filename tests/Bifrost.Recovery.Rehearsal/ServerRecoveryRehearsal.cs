// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Collections.Concurrent;
using System.Globalization;
using System.Net.Sockets;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Server;
using Bifrost.Server.Sdk;
using Bifrost.Testing;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using static Bifrost.Recovery.Rehearsal.Program;

namespace Bifrost.Recovery.Rehearsal;

internal static class ServerRecoveryRehearsal
{
    private const string Hook = "/opt/bifrost/bifrost-recovery";
    private const string Tenant = "tenant-rehearsal";
    private const string WorkflowName = "rehearsal-order-flow";
    private const string DeploymentId = "dep-rehearsal-v1";
    private static readonly string GraphDigest = new('b', 64);

    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
        TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
    };

    internal static async Task VerifyAsync()
    {
        await VerifyPhysicalPitrAsync();
        await VerifyPrimaryFailoverAsync();
    }

    private static async Task VerifyPhysicalPitrAsync()
    {
        string root = Directory.CreateDirectory("/tmp/server-pitr-rehearsal").FullName;
        Directory.SetCurrentDirectory(root);
        Directory.CreateDirectory("wal");
        Directory.CreateDirectory("backups");

        var step1RunsByScope = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var step2MemoRunsByScope = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var harness = new ServerLeaseFaultHarness();

        try
        {
            await HandleInitializeNodeAsync(root, step1RunsByScope, step2MemoRunsByScope, harness);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            foreach (string node in new[] { "restored", "primary" })
            {
                if (!File.Exists(Path.Combine(node, "postmaster.pid")))
                {
                    continue;
                }

                Run("pg_ctl", "-D", node, "-m", "immediate", "-w", "stop");
            }

            Directory.SetCurrentDirectory("/tmp");
        }

        static async ValueTask HandleInitializeNodeAsync(
            string root,
            ConcurrentDictionary<string, int> step1RunsByScope,
            ConcurrentDictionary<string, int> step2MemoRunsByScope,
            ServerLeaseFaultHarness harness)
        {
            InitializeNode("primary", 5571, $"""
                archive_mode = on
                archive_command = '{Hook} publish {root}/wal "%f" "%p"'

                """);

            string system = Query(5571, "SELECT system_identifier FROM pg_control_system()");
            string servicesPath = Path.Combine(root, "services.conf");
            File.WriteAllText(servicesPath, "[serverpitr]\nhost=/tmp\nport=5571\nuser=postgres\ndbname=postgres\n");
            Environment.SetEnvironmentVariable("PGSERVICEFILE", servicesPath);

            var backupReceipt = JsonNode.Parse(Run(
                Hook,
                "backup",
                "--store",
                "backups",
                "--backup-id",
                "serverpitr",
                "--service",
                "serverpitr",
                "--system-identifier",
                system))!;
            string manifestDigest = backupReceipt["manifestSha256"]!.GetValue<string>();
            Run(
                Hook,
                "verify-backup",
                "--base",
                "backups/serverpitr/base",
                "--backup-id",
                "serverpitr",
                "--system-identifier",
                system,
                "--manifest-sha256",
                manifestDigest);

            string targetLsn;
            string walSegment;
            string primaryConn = BuildSocketConnectionString(5571);
            await using (var pair = await StartUnixHttp2PairAsync(
                root,
                "pitr-live",
                primaryConn,
                harness,
                step1RunsByScope,
                step2MemoRunsByScope,
                stepLeaseDuration: TimeSpan.FromSeconds(1.5),
                enableBackgroundRecovery: false))
            {
                var preDone = await StartAndAttachAsync(pair.Runtime, "pre-pitr-done", 10);
                Require(preDone.Status == ServerWorkflowRunStatus.Succeeded && preDone.Revision == 3, "Pre-PITR run did not succeed at revision 3.");

                var midflightBarrier = harness.StopAt(ServerLeaseCheckpoint.AfterMemoWrite, attempt: 1);
                await StartWorkflowAsync(pair.Runtime, "midflight-pitr-run", 25);
                var parked = await midflightBarrier.Reached.WaitAsync(TimeSpan.FromSeconds(15));
                Require(parked.Credentials.Scope == "midflight-pitr-run", "Unexpected scope parked at PITR barrier.");
                Require(step2MemoRunsByScope["midflight-pitr-run"] == 1, "Mid-flight memo did not execute once before restore point.");

                string liveMidflightRow = Query(
                    5571,
                    $"SELECT status || '|' || COALESCE(current_node, '') || '|' || revision::text FROM bifrost_server.workflow_run WHERE tenant = '{Tenant}' AND workflow_name = '{WorkflowName}' AND scope = 'midflight-pitr-run'");
                Require(
                    liveMidflightRow == "Running|step-2|2",
                    $"Mid-flight workflow was no longer Running at step-2 when capturing restore point: '{liveMidflightRow}'.");

                targetLsn = Query(5571, "SELECT pg_create_restore_point('server_pitr_midflight')");
                walSegment = Query(5571, "SELECT pg_walfile_name('" + targetLsn + "'::pg_lsn)");

                var postDone = await StartAndAttachAsync(pair.Runtime, "post-pitr-run", 99);
                Require(postDone.Status == ServerWorkflowRunStatus.Succeeded, "Post-target workflow did not complete on primary.");

                midflightBarrier.Continue();
                var primaryMidflight = await pair.Runtime.AttachWorkflowAsync(Tenant, WorkflowName, 1, "midflight-pitr-run")
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(15));
                Require(primaryMidflight?.Status == ServerWorkflowRunStatus.Succeeded, "Mid-flight run did not finish on primary after barrier release.");

                Query(5571, "SELECT pg_switch_wal()");
                await WaitAsync(() => File.Exists(Path.Combine("wal", walSegment)));
            }

            NpgsqlConnection.ClearAllPools();
            Run("pg_ctl", "-D", "primary", "-m", "fast", "-w", "stop");
            Directory.Delete("primary", recursive: true);

            Run("cp", "-a", "backups/serverpitr/base", "restored");
            File.AppendAllText("restored/postgresql.conf", $"""
                cluster_name = 'server_pitr_restored'
                port = 5572
                archive_mode = off
                default_transaction_read_only = on
                restore_command = '{Hook} restore {root}/wal "%f" "%p"'
                recovery_target_name = 'server_pitr_midflight'
                recovery_target_timeline = '1'
                recovery_target_action = 'pause'

                """);
            File.WriteAllText("restored/recovery.signal", string.Empty);
            Run("pg_ctl", "-D", "restored", "-l", "restored.log", "-w", "start");

            await WaitAsync(() => Query(5572, "SELECT pg_is_wal_replay_paused()") == "t");
            Require(Query(5572, "SELECT pg_last_wal_replay_lsn()") == targetLsn, "Server PITR restore stopped at unexpected LSN.");
            Query(5572, "SELECT pg_promote(true, 30)");
            await WaitAsync(() => Query(5572, "SELECT pg_is_in_recovery()") == "f");
            Run("psql", "-XqAtw", "-h", "/tmp", "-p", "5572", "-d", "postgres", "-v", "ON_ERROR_STOP=1",
                "-c", "SET default_transaction_read_only = off",
                "-c", "ALTER SYSTEM SET default_transaction_read_only = off",
                "-c", "SELECT pg_reload_conf()");
            await WaitAsync(() => Query(5572, "SHOW default_transaction_read_only") == "off");

            string preRecoveryRow = Query(
                5572,
                $"SELECT status || '|' || COALESCE(current_node, '') || '|' || revision::text FROM bifrost_server.workflow_run WHERE tenant = '{Tenant}' AND workflow_name = '{WorkflowName}' AND scope = 'midflight-pitr-run'");
            Require(
                preRecoveryRow == "Running|step-2|2",
                $"Restored PITR database did not preserve mid-flight Running|step-2|2 state before recovery server boot: '{preRecoveryRow}'.");

            string restoredConn = BuildSocketConnectionString(5572);
            var recoveryHarness = new ServerLeaseFaultHarness();
            await using (var restoredPair = await StartUnixHttp2PairAsync(
                root,
                "pitr-restored",
                restoredConn,
                recoveryHarness,
                step1RunsByScope,
                step2MemoRunsByScope,
                stepLeaseDuration: TimeSpan.FromMilliseconds(300)))
            {
                var postSnapshot = await restoredPair.Runtime.QueryWorkflowStateAsync(Tenant, WorkflowName, 1, "post-pitr-run");
                Require(postSnapshot is null, "Post-restore-point workflow survived physical PITR rollback.");

                var preSnapshot = await restoredPair.Runtime.QueryWorkflowStateAsync(Tenant, WorkflowName, 1, "pre-pitr-done");
                Require(preSnapshot is { Status: ServerWorkflowRunStatus.Succeeded, Revision: 3 }, "Pre-PITR workflow snapshot corrupted after PITR.");

                var recovered = await restoredPair.Runtime.AttachWorkflowAsync(Tenant, WorkflowName, 1, "midflight-pitr-run")
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(15));
                Require(recovered is not null, "Mid-flight workflow missing after PITR.");
                Require(recovered!.Status == ServerWorkflowRunStatus.Succeeded, $"Expected recovered PITR status Succeeded, got {recovered.Status}.");
                Require(recovered.Revision == 3, $"Expected recovered PITR revision 3, got {recovered.Revision}.");
                Require(step1RunsByScope["midflight-pitr-run"] == 1, "Step 1 re-executed after PITR instead of resuming from step-2 checkpoint.");
                Require(step2MemoRunsByScope["midflight-pitr-run"] == 1, "Committed step-2 sub-step memo re-executed after PITR.");
                Require(ToJsonElement(recovered.State.Payload).GetProperty("finalTotal").GetInt32() == ((25 + 5) * 3), "Recovered PITR final state mismatch.");

                string visitedJson = Query(
                    5572,
                    $"SELECT COALESCE((SELECT jsonb_agg(cp.node_key ORDER BY cp.revision ASC)::text FROM bifrost_server.workflow_checkpoint cp WHERE cp.run_id = wr.run_id AND cp.node_key IS NOT NULL), '[]') FROM bifrost_server.workflow_run wr WHERE wr.tenant = '{Tenant}' AND wr.workflow_name = '{WorkflowName}' AND wr.scope = 'midflight-pitr-run'");
                using var visitedDoc = JsonDocument.Parse(visitedJson);
                string[] visited = visitedDoc.RootElement.EnumerateArray().Select(e => e.GetString()!).ToArray();
                Require(visited.SequenceEqual(["step-1", "step-2"]), $"Unexpected visited_nodes after PITR: {visitedJson}");
            }

            Console.WriteLine($"Verified physical PITR of Bifrost.Server at {targetLsn} with zero forked cursors, zero lost steps, and inline memo replay.");
        }
    }

    private static async Task VerifyPrimaryFailoverAsync()
    {
        string root = Directory.CreateDirectory("/tmp/server-failover-rehearsal").FullName;
        Directory.SetCurrentDirectory(root);

        var step1RunsByScope = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var step2MemoRunsByScope = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var harness = new ServerLeaseFaultHarness();

        try
        {
            await HandleInitializeNodeAsync(root, step1RunsByScope, step2MemoRunsByScope, harness);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            foreach (string node in new[] { "standby", "primary" })
            {
                if (!File.Exists(Path.Combine(node, "postmaster.pid")))
                {
                    continue;
                }

                Run("pg_ctl", "-D", node, "-m", "immediate", "-w", "stop");
            }

            Directory.SetCurrentDirectory("/tmp");
        }

        static async ValueTask HandleInitializeNodeAsync(
            string root,
            ConcurrentDictionary<string, int> step1RunsByScope,
            ConcurrentDictionary<string, int> step2MemoRunsByScope,
            ServerLeaseFaultHarness harness)
        {
            InitializeNode("primary", 5573, """
                wal_level = replica
                max_wal_senders = 8

                """);

            Run("pg_basebackup", "-h", "/tmp", "-p", "5573", "-D", "standby", "-c", "fast", "-X", "stream");
            File.AppendAllText("standby/postgresql.auto.conf", """
                port = 5574
                unix_socket_directories = '/tmp'
                listen_addresses = ''
                cluster_name = 'server_failover_standby'
                primary_conninfo = 'host=/tmp port=5573 user=postgres application_name=standby'

                """);
            File.WriteAllText("standby/standby.signal", string.Empty);
            Run("pg_ctl", "-D", "standby", "-l", "standby.log", "-w", "start");

            Query(5573, "ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (standby)'");
            Query(5573, "SELECT pg_reload_conf()");
            await WaitAsync(() =>
                Query(5573, "SELECT count(*) FROM pg_stat_replication WHERE application_name = 'standby' AND state = 'streaming' AND sync_state = 'sync'") == "1");

            string primaryConn = BuildSocketConnectionString(5573);
            var livePair = await StartUnixHttp2PairAsync(
                root,
                "failover-primary",
                primaryConn,
                harness,
                step1RunsByScope,
                step2MemoRunsByScope,
                stepLeaseDuration: TimeSpan.FromSeconds(1.5),
                enableBackgroundRecovery: false);
            try
            {
                var midflightBarrier = harness.StopAt(ServerLeaseCheckpoint.AfterMemoWrite, attempt: 1);
                await StartWorkflowAsync(livePair.Runtime, "failover-midflight-run", 40);
                var parked = await midflightBarrier.Reached.WaitAsync(TimeSpan.FromSeconds(15));
                Require(parked.Credentials.Scope == "failover-midflight-run", "Unexpected scope parked before primary failover.");
                Require(step2MemoRunsByScope["failover-midflight-run"] == 1, "Memo did not commit once before primary kill.");

                string liveMidflightRow = Query(
                    5573,
                    $"SELECT status || '|' || COALESCE(current_node, '') || '|' || revision::text FROM bifrost_server.workflow_run WHERE tenant = '{Tenant}' AND workflow_name = '{WorkflowName}' AND scope = 'failover-midflight-run'");
                Require(
                    liveMidflightRow == "Running|step-2|2",
                    $"Mid-flight workflow was no longer Running at step-2 before primary kill: '{liveMidflightRow}'.");

                string primaryFlushLsn = Query(5573, "SELECT pg_current_wal_flush_lsn()");
                await WaitAsync(() => Query(5574, $"SELECT pg_last_wal_replay_lsn() >= '{primaryFlushLsn}'::pg_lsn") == "t");

                Run("pg_ctl", "-D", "primary", "-m", "immediate", "-w", "stop");
                midflightBarrier.Interrupt();
            }
            finally
            {
                await DisposePairQuietlyAsync(livePair);
                NpgsqlConnection.ClearAllPools();
            }

            Require(Query(5574, "SELECT pg_promote(true, 20)") == "t", "Standby pg_promote failed.");
            await WaitAsync(() => Query(5574, "SELECT pg_is_in_recovery()") == "f");

            string preFailoverRow = Query(
                5574,
                $"SELECT status || '|' || COALESCE(current_node, '') || '|' || revision::text FROM bifrost_server.workflow_run WHERE tenant = '{Tenant}' AND workflow_name = '{WorkflowName}' AND scope = 'failover-midflight-run'");
            Require(
                preFailoverRow == "Running|step-2|2",
                $"Promoted standby did not preserve mid-flight Running|step-2|2 state before recovery server boot: '{preFailoverRow}'.");

            string promotedConn = BuildSocketConnectionString(5574);
            var standbyHarness = new ServerLeaseFaultHarness();
            await using (var promotedPair = await StartUnixHttp2PairAsync(
                root,
                "failover-standby",
                promotedConn,
                standbyHarness,
                step1RunsByScope,
                step2MemoRunsByScope,
                stepLeaseDuration: TimeSpan.FromMilliseconds(300)))
            {
                var recovered = await promotedPair.Runtime.AttachWorkflowAsync(Tenant, WorkflowName, 1, "failover-midflight-run")
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(15));
                Require(recovered is not null, "Mid-flight workflow missing on promoted standby.");
                Require(recovered!.Status == ServerWorkflowRunStatus.Succeeded, $"Expected promoted standby status Succeeded, got {recovered.Status}.");
                Require(recovered.Revision == 3, $"Expected promoted standby revision 3, got {recovered.Revision}.");
                Require(step1RunsByScope["failover-midflight-run"] == 1, "Step 1 duplicated across primary failover.");
                Require(step2MemoRunsByScope["failover-midflight-run"] == 1, "Step 2 memo duplicated across primary failover.");
                Require(ToJsonElement(recovered.State.Payload).GetProperty("finalTotal").GetInt32() == ((40 + 5) * 3), "Promoted standby final state mismatch.");

                string visitedJson = Query(
                    5574,
                    $"SELECT COALESCE((SELECT jsonb_agg(cp.node_key ORDER BY cp.revision ASC)::text FROM bifrost_server.workflow_checkpoint cp WHERE cp.run_id = wr.run_id AND cp.node_key IS NOT NULL), '[]') FROM bifrost_server.workflow_run wr WHERE wr.tenant = '{Tenant}' AND wr.workflow_name = '{WorkflowName}' AND wr.scope = 'failover-midflight-run'");
                using var visitedDoc = JsonDocument.Parse(visitedJson);
                string[] visited = visitedDoc.RootElement.EnumerateArray().Select(e => e.GetString()!).ToArray();
                Require(visited.SequenceEqual(["step-1", "step-2"]), $"Unexpected visited_nodes after pg_promote failover: {visitedJson}");
            }

            Console.WriteLine("Verified synchronous pg_promote primary failover of Bifrost.Server with zero forked cursors, zero lost steps, and inline memo replay.");
        }
    }

    private static async Task<ServerWorkflowSnapshot> StartAndAttachAsync(ServerWorkflowRuntime runtime, string scope, int seedAmount)
    {
        await StartWorkflowAsync(runtime, scope, seedAmount);
        var settled = await runtime.AttachWorkflowAsync(Tenant, WorkflowName, 1, scope)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(15));
        Require(settled is not null, $"Workflow '{scope}' returned null from AttachWorkflowAsync.");
        return settled!;
    }

    private static async Task StartWorkflowAsync(ServerWorkflowRuntime runtime, string scope, int seedAmount)
    {
        JsonElement payload = JsonSerializer.SerializeToElement(new { amount = seedAmount, intermediate = 0, finalTotal = 0 }, WireOptions);
        await runtime.StartWorkflowAsync(
            Tenant,
            new ServerWorkflowStartRequest
            {
                WorkflowName = WorkflowName,
                WorkflowVersion = 1,
                Scope = scope,
                DeploymentId = DeploymentId,
                InitialState = MakeEnvelope(payload),
            });
    }

    private static async Task<ServerWorkerPair> StartUnixHttp2PairAsync(
        string root,
        string tag,
        string connectionString,
        ServerLeaseFaultHarness harness,
        ConcurrentDictionary<string, int> step1RunsByScope,
        ConcurrentDictionary<string, int> step2MemoRunsByScope,
        TimeSpan stepLeaseDuration,
        bool enableBackgroundRecovery = true)
    {
        string workerSock = Path.Combine(root, $"{tag}-worker.sock");
        string serverSock = Path.Combine(root, $"{tag}-server.sock");
        DeleteIfExists(workerSock);
        DeleteIfExists(serverSock);

        Uri workerUri = new("http://bifrost-worker.internal");
        Uri serverUri = new("http://bifrost-server.internal");

        var workerBuilder = WebApplication.CreateSlimBuilder();
        workerBuilder.Logging.ClearProviders();
        workerBuilder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.ListenUnixSocket(workerSock, listen => listen.Protocols = HttpProtocols.Http2);
        });

        workerBuilder.Services.AddBifrostHandlerSdk(
            opts =>
            {
                opts.DeploymentName = DeploymentId;
                opts.ServerBaseUri = serverUri;
                opts.HeartbeatInterval = TimeSpan.FromMilliseconds(100);
                opts.ServerHttpMessageHandlerFactory = () => CreateUnixHttp2Handler(serverSock);
            },
            registry =>
            {
                registry
                    .AddWorkflowEvaluator(WorkflowName, 1, "rehearsal.state", 1, (item, _) =>
                    {
                        if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                        {
                            int amount = ToJsonElement(item.CurrentState!.Payload).GetProperty("amount").GetInt32();
                            return ValueTask.FromResult(new BindingEvaluateResultV1
                            {
                                ItemId = item.ItemId,
                                Succeeded = true,
                                Continuation = new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = 0,
                                    NextState = item.CurrentState,
                                    NextNode = "step-1",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = new StagedDispatchIntentV1
                                    {
                                        JobName = "rehearsal-step-1",
                                        JobVersion = 1,
                                        Request = new StepPayload(amount),
                                        RequestSchemaId = "rehearsal.step1",
                                        OperationKey = "op-step-1",
                                        DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                    },
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = false,
                        });
                    })
                    .AddJobHandler<StepPayload, StepPayload>(
                        "rehearsal-step-1",
                        1,
                        (ctx, input, _) =>
                        {
                            string scope = ctx.ContinuationContext!.Scope;
                            step1RunsByScope.AddOrUpdate(scope, 1, static (_, c) => c + 1);
                            int nextVal = input.Value + 5;
                            JsonElement stateJson = JsonSerializer.SerializeToElement(
                                new { amount = input.Value, intermediate = nextVal, finalTotal = 0 },
                                WireOptions);
                            ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = ctx.ContinuationContext.ExpectedRunRevision,
                                NextState = MakeEnvelope(stateJson),
                                NextNode = "step-2",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = new StagedDispatchIntentV1
                                {
                                    JobName = "rehearsal-step-2",
                                    JobVersion = 1,
                                    Request = new StepPayload(nextVal),
                                    RequestSchemaId = "rehearsal.step2",
                                    OperationKey = "op-step-2",
                                    DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                },
                            });
                            return ValueTask.FromResult(new StepPayload(nextVal));
                        })
                    .AddJobHandler<StepPayload, StepPayload>(
                        "rehearsal-step-2",
                        1,
                        async (ctx, input, ct) =>
                        {
                            string scope = ctx.ContinuationContext?.Scope ?? "unknown";
                            int computed = await ctx.RunAsync(
                                "step2-memo",
                                _ =>
                                {
                                    step2MemoRunsByScope.AddOrUpdate(scope, 1, static (_, c) => c + 1);
                                    return ValueTask.FromResult(input.Value * 3);
                                },
                                schemaId: "rehearsal.memo",
                                cancellationToken: ct);

                            var creds = new CapturedLeaseCredentials(
                                ctx.Tenant,
                                scope,
                                ctx.InvocationId,
                                ctx.WorkId,
                                ctx.EffectScope,
                                ctx.LeaseToken,
                                ctx.Generation,
                                ctx.Attempt);
                            await harness.ReachAsync(ServerLeaseCheckpoint.AfterMemoWrite, creds, cancellationToken: ct);

                            JsonElement doneState = JsonSerializer.SerializeToElement(
                                new { amount = input.Value - 5, intermediate = input.Value, finalTotal = computed },
                                WireOptions);
                            ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                                NextState = MakeEnvelope(doneState),
                                NextNode = null,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            });
                            return new StepPayload(computed);
                        });
            });

        var workerApp = workerBuilder.Build();
        workerApp.MapBifrostHandlerSdk();
        await workerApp.StartAsync();

        var serverBuilder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        serverBuilder.Logging.ClearProviders();
        serverBuilder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.ListenUnixSocket(serverSock, listen => listen.Protocols = HttpProtocols.Http2);
        });

        serverBuilder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultHandlerBaseUri = workerUri;
            opts.DefaultPoolCapacity = 16;
            opts.StepLeaseDuration = stepLeaseDuration;
            opts.EnableBackgroundRecovery = enableBackgroundRecovery;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
            opts.HandlerHttpMessageHandlerFactory = () => CreateUnixHttp2Handler(workerSock);
        });

        var serverApp = serverBuilder.Build();
        serverApp.MapBifrostServer();
        await serverApp.StartAsync();

        var runtime = serverApp.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.RegisterWorkflowRoute(DeploymentId, GraphDigest, WorkflowName, 1);

        return new ServerWorkerPair(serverApp, workerApp, runtime, serverSock, workerSock);
    }

    private static SocketsHttpHandler CreateUnixHttp2Handler(string socketPath) =>
        new()
        {
            EnableMultipleHttp2Connections = true,
            ConnectCallback = async (_, ct) =>
            {
                var socket = new Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
                try
                {
                    await socket.ConnectAsync(new UnixDomainSocketEndPoint(socketPath), ct);
                    return new NetworkStream(socket, ownsSocket: true);
                }
                catch
                {
                    socket.Dispose();
                    throw;
                }
            },
        };

    private static JsonElement ToJsonElement(object? raw) =>
        raw is JsonElement el ? el : JsonSerializer.SerializeToElement(raw, WireOptions);

    private static StateEnvelopeV1 MakeEnvelope(JsonElement payload) =>
        new()
        {
            SchemaId = "rehearsal.state",
            SchemaVersion = 1,
            Digest = ServerStepStore.ComputePrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };

    private static string BuildSocketConnectionString(int port) =>
        string.Create(CultureInfo.InvariantCulture, $"Host=/tmp;Port={port};Database=postgres;Username=postgres;Pooling=true;Maximum Pool Size=32");

    private static void InitializeNode(string name, int port, string extraConfig = "")
    {
        Run("initdb", "-D", name, "-A", "trust", "--no-locale");
        File.AppendAllText(Path.Combine(name, "postgresql.conf"), $"""
            listen_addresses = ''
            unix_socket_directories = '/tmp'
            port = {port}
            cluster_name = '{name}'
            {extraConfig}
            """);
        Run("pg_ctl", "-D", name, "-l", name + ".log", "-w", "start");
    }

    private static string Query(int port, string sql) =>
        Run("psql", "-XqAtw", "-h", "/tmp", "-p", port.ToString(CultureInfo.InvariantCulture), "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c", sql);

    private static async Task DisposePairQuietlyAsync(ServerWorkerPair pair)
    {
        try
        {
            await pair.DisposeAsync();
        }
        catch (PostgresException)
        {
        }
        catch (NpgsqlException)
        {
        }
        catch (OperationCanceledException)
        {
        }
    }

    private static void DeleteIfExists(string path)
    {
        if (File.Exists(path))
        {
            File.Delete(path);
        }
    }

    private sealed record StepPayload(int Value);

    private sealed record ServerWorkerPair(
        WebApplication ServerApp,
        WebApplication WorkerApp,
        ServerWorkflowRuntime Runtime,
        string ServerSocketPath,
        string WorkerSocketPath) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            using var stopCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            try
            {
                await this.ServerApp.StopAsync(stopCts.Token);
            }
            catch (OperationCanceledException)
            {
            }

            await this.ServerApp.DisposeAsync();

            using var workerStopCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            try
            {
                await this.WorkerApp.StopAsync(workerStopCts.Token);
            }
            catch (OperationCanceledException)
            {
            }

            await this.WorkerApp.DisposeAsync();
            DeleteIfExists(this.ServerSocketPath);
            DeleteIfExists(this.WorkerSocketPath);
        }
    }
}
