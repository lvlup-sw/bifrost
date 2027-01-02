// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.WalDedup.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Shared;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// Verifies PR 2.2 (<c>StagedDispatchEnvelope</c> WAL deduplication): deterministic dispatches omit duplicate
/// payload JSON from <c>workflow_run.staged_dispatch</c> and <c>workflow_checkpoint.staged_dispatch</c>,
/// reconstruct inputs faithfully across cold-host crash recovery (U-12), and keep 32 KiB random-payload Server
/// WAL within 1.10x of the Embedded checkpoint floor.
/// </summary>
public sealed partial class ServerDeploymentRegistryTests
{
    private const string PayloadSchemaId = "wal.payload.v1";
    private const string PayloadShape =
        """{"closed":true,"properties":{"count":{"maximum":9007199254740991,"minimum":0,"type":"integer"},"payload":{"type":"string"}},"required":["count","payload"],"type":"object"}""";

    private static readonly string PayloadShapeDigest = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(PayloadShape)));

    /// <summary>
    /// Verifies that <see cref="ServerWorkflowRuntime.BuildStagedDispatchEnvelope"/> emits compact
    /// <see cref="StagedDispatchEnvelope.ReconstructibleFromCheckpoint"/> entries without <c>"q"</c> when
    /// reconstructible from <c>state_envelope</c> or a pinned portable program, preserves explicit payloads
    /// for custom non-program requests, and round-trips every format including legacy <c>"q"</c> rows.
    /// </summary>
    [Test]
    public async Task StagedDispatchEnvelopeDeduplicatesAndRoundTripsAllFormats()
    {
        string blob = CreateIncompressiblePayload(32 * 1024, seed: 17);
        JsonElement statePayload = JsonSerializer.SerializeToElement(new { count = 1, payload = blob });
        var stateEnvelope = MakePayloadStateEnvelope(statePayload);
        var identityDispatch = new StagedDispatchIntentV1
        {
            JobName = "work",
            JobVersion = 1,
            OperationKey = "op-1",
            RequestSchemaId = PayloadSchemaId,
            DeadlineUtc = "9000-01-01T00:00:00.000Z",
            Request = statePayload.Clone(),
        };

        var stateRef = ServerWorkflowRuntime.BuildStagedDispatchEnvelope(
            identityDispatch,
            stateEnvelope,
            statePayload,
            isPortableProgram: false);
        await Assert.That(stateRef is StagedDispatchEnvelope.ReconstructibleFromCheckpoint).IsTrue();
        string stateRefJson = stateRef.ToStoredJson();
        await Assert.That(stateRefJson.Length).IsLessThan(512);
        await Assert.That(stateRefJson.Contains("\"q\"", StringComparison.Ordinal)).IsFalse();
        await Assert.That(stateRefJson.Contains("\"r\":\"s\"", StringComparison.Ordinal)).IsTrue();

        var hydratedStateRef = ServerWorkflowRuntime.DeserializeStoredStagedDispatch(stateRefJson, statePayload, out bool needsProgram1);
        await Assert.That(needsProgram1).IsFalse();
        await Assert.That(hydratedStateRef).IsNotNull();
        await Assert.That(((JsonElement)hydratedStateRef!.Request!).GetProperty("payload").GetString()).IsEqualTo(blob);

        JsonElement transformedRequest = JsonSerializer.SerializeToElement(new { count = 99, payload = blob });
        var transformedDispatch = identityDispatch with { Request = transformedRequest };
        var programRef = ServerWorkflowRuntime.BuildStagedDispatchEnvelope(
            transformedDispatch,
            stateEnvelope,
            statePayload,
            isPortableProgram: true);
        await Assert.That(programRef is StagedDispatchEnvelope.ReconstructibleFromCheckpoint).IsTrue();
        string programRefJson = programRef.ToStoredJson();
        await Assert.That(programRefJson.Length).IsLessThan(512);
        await Assert.That(programRefJson.Contains("\"q\"", StringComparison.Ordinal)).IsFalse();
        await Assert.That(programRefJson.Contains("\"r\":\"p\"", StringComparison.Ordinal)).IsTrue();

        var hydratedProgramRef = ServerWorkflowRuntime.DeserializeStoredStagedDispatch(programRefJson, statePayload, out bool needsProgram2);
        await Assert.That(needsProgram2).IsTrue();
        await Assert.That(hydratedProgramRef).IsNotNull();
        await Assert.That(hydratedProgramRef!.JobName).IsEqualTo("work");

        var explicitEnv = ServerWorkflowRuntime.BuildStagedDispatchEnvelope(
            transformedDispatch,
            stateEnvelope,
            statePayload,
            isPortableProgram: false);
        await Assert.That(explicitEnv is StagedDispatchEnvelope.ExplicitPayload).IsTrue();
        string explicitJson = explicitEnv.ToStoredJson();
        await Assert.That(explicitJson.Contains("\"q\"", StringComparison.Ordinal)).IsTrue();

        var hydratedExplicit = ServerWorkflowRuntime.DeserializeStoredStagedDispatch(explicitJson, statePayload: null, out bool needsProgram3);
        await Assert.That(needsProgram3).IsFalse();
        await Assert.That(((JsonElement)hydratedExplicit!.Request!).GetProperty("count").GetInt32()).IsEqualTo(99);
    }

    /// <summary>Malformed checkpoint references or unavailable checkpoint state cannot be treated as an empty request.</summary>
    [Test]
    [Arguments("\"r\":\"unrecognized\"", true)]
    [Arguments("\"r\":\"s\"", false)]
    [Arguments("\"r\":\"p\"", false)]
    [Arguments("\"q\":42,\"r\":\"p\"", true)]
    [Arguments("\"other\":1", true)]
    public async Task MissingOrAmbiguousStoredInputIsRejectedBeforeDispatch(string source, bool hasState)
    {
        string json = $$$"""{"j":"work","k":"stable","s":"input","u":"2030-01-01T00:00:00Z",{{{source}}}}""";
        var failure = Assert.Throws<JsonException>(() =>
            ServerWorkflowRuntime.DeserializeStoredStagedDispatch(json, statePayload: null, out _, hasState: hasState));
        await Assert.That(failure).IsNotNull();
    }

    /// <summary>
    /// Verifies that both state-identity (<c>"r":"s"</c>) and custom-expression (<c>"r":"p"</c>) 32 KiB
    /// portable runs store compact <c>staged_dispatch</c> rows without <c>"q"</c>, and recover cleanly on a
    /// cold replacement host after the original host crashes mid-run.
    /// </summary>
    [Test]
    public async Task Server32KiBStagedDispatchOmitsDuplicatePayloadAndRecoversOnColdHost()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        string blob = CreateIncompressiblePayload(32 * 1024, seed: 42);
        var enteredSecondStep = new DeterministicLatch();
        var releaseSecondStep = new DeterministicLatch();
        int stepTwoEntered = 0;

        await using var worker = await StartSdkWorkerAsync("wal-dedup-recovery-worker", builder => builder
            .AddJobContract(PayloadContract())
            .AddRawJobHandler("work", 1, async (_, input, ct) =>
            {
                int count = input.GetProperty("count").GetInt32();
                string payload = input.GetProperty("payload").GetString()!;
                if (count is 1 or 201 && Interlocked.Increment(ref stepTwoEntered) <= 2)
                {
                    if (Volatile.Read(ref stepTwoEntered) == 2)
                    {
                        enteredSecondStep.Release();
                    }

                    await releaseSecondStep.WaitAsync(TimeSpan.FromSeconds(15), ct);
                }

                return JsonSerializer.SerializeToElement(new { count = count + 1, payload });
            }, PayloadSchemaId, PayloadSchemaId));

        var hostA = await StartPortableHostAsync(db.ConnectionString, counter: null, configure: static opts =>
        {
            opts.StepLeaseDuration = TimeSpan.FromSeconds(1);
            opts.EnableBackgroundRecovery = false;
        });
        try
        {
            var registryA = hostA.App.Services.GetRequiredService<ServerDeploymentRegistry>();
            await registryA.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-wal-recovery", BaseUri = worker.BaseUri });
            await PublishAndActivateAsync(hostA.BaseUri, PayloadProgram(string.Join(',', PayloadChainFlow(), ProjectedPayloadChainFlow())));

            var runtimeA = hostA.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            await runtimeA.StartWorkflowAsync(PortableTenant, PayloadStart("payload-chain", "crash-state-ref", blob));
            await runtimeA.StartWorkflowAsync(PortableTenant, PayloadStart("projected-chain", "crash-program-ref", blob));
            await enteredSecondStep.WaitAsync(TimeSpan.FromSeconds(15));
        }
        finally
        {
            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(hostA.App, ShutdownMode.SimulatedCrash);

            releaseSecondStep.Release();
            await hostA.App.DisposeAsync();
        }

        await ExpireActiveStepLeasesAsync(db.ConnectionString);

        long maxStagedBytes = await MaxStagedDispatchBytesAsync(db.ConnectionString);
        long rowsWithExplicitQ = await CountAsync(
            db.ConnectionString,
            "SELECT count(*) FROM bifrost_server.workflow_checkpoint cp JOIN bifrost_server.workflow_run r ON r.run_id = cp.run_id WHERE r.tenant = $1 AND NULLIF(cp.staged_dispatch, '')::jsonb ? 'q'",
            PortableTenant);
        await Assert.That(maxStagedBytes).IsLessThan(512L);
        await Assert.That(rowsWithExplicitQ).IsEqualTo(0L);

        await using var hostB = await StartClientHostAsync(db.ConnectionString);
        var runtimeB = hostB.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registryB = hostB.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registryB.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-wal-recovery", BaseUri = worker.BaseUri });

        var finishedIdentity = await WaitForRunAsync(runtimeB, "payload-chain", "crash-state-ref", static r => r.Status == ServerWorkflowRunStatus.Succeeded);
        var finishedProjected = await WaitForRunAsync(runtimeB, "projected-chain", "crash-program-ref", static r => r.Status == ServerWorkflowRunStatus.Succeeded);

        JsonElement identityFinal = (JsonElement)finishedIdentity.State.Payload!;
        JsonElement projectedFinal = (JsonElement)finishedProjected.State.Payload!;
        await Assert.That(identityFinal.GetProperty("count").GetInt32()).IsEqualTo(3);
        await Assert.That(identityFinal.GetProperty("payload").GetString()).IsEqualTo(blob);
        await Assert.That(projectedFinal.GetProperty("count").GetInt32()).IsEqualTo(303);
        await Assert.That(projectedFinal.GetProperty("payload").GetString()).IsEqualTo(blob);
    }

    /// <summary>
    /// Measures PostgreSQL WAL bytes via <c>pg_current_wal_lsn()</c> for 3-step 32 KiB incompressible-payload
    /// workflows on <c>Bifrost.Server</c> and asserts that Server WAL stays within <c>1.10x</c> of the
    /// Embedded checkpoint WAL floor (<c>(M + 1) * P</c>) with zero <c>"q"</c> payload duplication.
    /// </summary>
    [Test]
    [NotInParallel]
    public async Task Server32KiBRandomPayloadWalMatchesEmbeddedFloorWithinTenPercent()
    {
        await using var db = await PrivateDatabase.CreateAsync(ServerPerformanceDatabase.GetConnectionString());
        await using var worker = await StartSdkWorkerAsync("wal-guard-worker", builder => builder
            .AddJobContract(PayloadContract())
            .AddRawJobHandler("work", 1, (_, input, _) => ValueTask.FromResult(
                JsonSerializer.SerializeToElement(new
                {
                    count = input.GetProperty("count").GetInt32() + 1,
                    payload = input.GetProperty("payload").GetString()!,
                })), PayloadSchemaId, PayloadSchemaId));
        await using var server = await StartPortableHostAsync(db.ConnectionString, new ExchangeCounter(), configure: static opts => opts.EnableBackgroundRecovery = false);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-wal-guard", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PayloadProgram(PayloadChainFlow()));

        string warmBlob = CreateIncompressiblePayload(32 * 1024, seed: 1);
        await RunPayloadThreeStepsAsync(runtime, "wal-warm", warmBlob);

        const int measuredRuns = 8;
        string[] payloads = new string[measuredRuns];
        for (int i = 0; i < measuredRuns; i++)
        {
            payloads[i] = CreateIncompressiblePayload(32 * 1024, seed: 100 + i);
        }

        string serverStartLsn = await ReadCurrentWalLsnAsync(db.ConnectionString);
        for (int i = 0; i < measuredRuns; i++)
        {
            var done = await RunPayloadThreeStepsAsync(runtime, $"wal-srv-{i}", payloads[i]);
            await Assert.That(done.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        }

        long serverWalBytes = await ReadWalBytesSinceAsync(db.ConnectionString, serverStartLsn);

        string embeddedStartLsn = await ReadCurrentWalLsnAsync(db.ConnectionString);
        await ExecuteEmbeddedEquivalentThreeStepRunsAsync(db.ConnectionString, payloads);
        long embeddedWalBytes = await ReadWalBytesSinceAsync(db.ConnectionString, embeddedStartLsn);

        long maxStagedBytes = await MaxStagedDispatchBytesAsync(db.ConnectionString);
        await RecordWalPairAsync(measuredRuns, serverWalBytes, embeddedWalBytes, maxStagedBytes);
        await Assert.That(maxStagedBytes).IsLessThan(512L);
        await Assert.That(serverWalBytes).IsGreaterThan(0L);
        await Assert.That(embeddedWalBytes).IsGreaterThan(0L);
        double ratio = (double)serverWalBytes / embeddedWalBytes;
        await Assert.That(ratio).IsLessThanOrEqualTo(1.10).Because(
            $"Server WAL ({serverWalBytes} B, {serverWalBytes / measuredRuns} B/run) exceeded 1.10x Embedded floor ({embeddedWalBytes} B, {embeddedWalBytes / measuredRuns} B/run); ratio={ratio:F3}");
    }

    /// <summary>
    /// Verifies that a format 4 portable workflow whose entry resolves immediately to <c>End.Emit</c>
    /// persists its <c>workflow_emission_receipt</c> atomically with the terminal run row (M13).
    /// </summary>
    [Test]
    public async Task ImmediateEndEmitStartPersistsEmissionReceiptAtomicallyWithSucceededRun()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var server = await StartClientHostAsync(db.ConnectionString);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        string immediateEmitFlow = $$$$"""
            {"key":{"name":"emit-immediate","version":1},"stateSchema":"{{{{PayloadSchemaId}}}}","entry":"finish","steps":[
             {"kind":"End","key":"finish","emit":{"messageSchema":"{{{{PayloadSchemaId}}}}","messageVersion":1,"projection":{{{{Field()}}}}} }]}
            """;
        await PublishAndActivateAsync(server.BaseUri, PayloadProgram(immediateEmitFlow));

        await runtime.StartWorkflowAsync(PortableTenant, PayloadStart("emit-immediate", "emit-immediate-1", "emitted-payload"));
        var finished = await WaitForRunAsync(runtime, "emit-immediate", "emit-immediate-1", static r => r.Status == ServerWorkflowRunStatus.Succeeded);

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        long receiptCount = await CountAsync(
            db.ConnectionString,
            "SELECT count(*) FROM bifrost_server.workflow_emission_receipt WHERE tenant = $1 AND scope = 'emit-immediate-1' AND end_node = 'finish'",
            PortableTenant);
        await Assert.That(receiptCount).IsEqualTo(1L);
    }

    /// <summary>
    /// Verifies that an elapsed <c>admissionDeadline</c> throws <see cref="TimeoutException"/> and rolls back
    /// with zero persisted runs, emission receipts, timers, or signal cursors across every start shape:
    /// dispatch (lane), immediate <c>End</c> (lane), immediate <c>End.Emit</c> (direct side-record tx),
    /// initial <c>Sleep</c> wait (direct wait tx), and initial <c>Signal</c> wait (direct wait tx).
    /// </summary>
    [Test]
    public async Task StartWithDeadlineAsyncRejectsElapsedDeadlineAcrossAllStartShapes()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var server = await StartClientHostAsync(db.ConnectionString);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        string immediateEndFlow = $$$$"""
            {"key":{"name":"end-immediate","version":1},"stateSchema":"{{{{PayloadSchemaId}}}}","entry":"finish","steps":[
             {"kind":"End","key":"finish"}]}
            """;
        string immediateEmitFlow = $$$$"""
            {"key":{"name":"emit-immediate","version":1},"stateSchema":"{{{{PayloadSchemaId}}}}","entry":"finish","steps":[
             {"kind":"End","key":"finish","emit":{"messageSchema":"{{{{PayloadSchemaId}}}}","messageVersion":1,"projection":{{{{Field()}}}}} }]}
            """;
        string immediateSleepFlow = $$$$"""
            {"key":{"name":"sleep-immediate","version":1},"stateSchema":"{{{{PayloadSchemaId}}}}","entry":"nap","steps":[
             {"kind":"Sleep","key":"nap","duration":{"kind":"literal","value":{"type":"duration","value":"PT60S"}},"routes":[{"kind":"Next","label":"next","target":"finish"}]},
             {"kind":"End","key":"finish"}]}
            """;
        string immediateSignalFlow = $$$$"""
            {"key":{"name":"signal-immediate","version":1},"stateSchema":"{{{{PayloadSchemaId}}}}","entry":"wait","steps":[
             {"kind":"Signal","key":"wait","timeout":"PT3600S","signal":{"signalName":"go","payloadSchema":"{{{{PayloadSchemaId}}}}"},"routes":[
              {"kind":"Signaled","label":"signaled","target":"finish","expression":{"kind":"field","input":"payload","path":[]}},
              {"kind":"TimedOut","label":"timed-out","target":"finish","expression":{{{{Field()}}}} }]},
             {"kind":"End","key":"finish"}]}
            """;
        await PublishAndActivateAsync(
            server.BaseUri,
            PayloadProgram(string.Join(',', PayloadChainFlow(), immediateEndFlow, immediateEmitFlow, immediateSleepFlow, immediateSignalFlow)));

        DateTimeOffset elapsed = DateTimeOffset.UtcNow.AddSeconds(-5);
        string[] workflows = ["payload-chain", "end-immediate", "emit-immediate", "sleep-immediate", "signal-immediate"];
        foreach (string workflow in workflows)
        {
            string scope = $"expired-{workflow}";
            await Assert.That(() => runtime.StartWithDeadlineAsync(
                PortableTenant,
                PayloadStart(workflow, scope, "expired-payload"),
                elapsed,
                CancellationToken.None).AsTask()).Throws<TimeoutException>();
        }

        long persistedRuns = await CountAsync(
            db.ConnectionString,
            "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope LIKE 'expired-%'",
            PortableTenant);
        long persistedReceipts = await CountAsync(
            db.ConnectionString,
            "SELECT count(*) FROM bifrost_server.workflow_emission_receipt WHERE tenant = $1 AND scope LIKE 'expired-%'",
            PortableTenant);
        long persistedTimers = await CountAsync(
            db.ConnectionString,
            "SELECT count(*) FROM bifrost_server.workflow_timer WHERE tenant = $1 AND scope LIKE 'expired-%'",
            PortableTenant);
        long persistedCursors = await CountAsync(
            db.ConnectionString,
            "SELECT count(*) FROM bifrost_server.workflow_signal_cursor WHERE tenant = $1 AND scope LIKE 'expired-%'",
            PortableTenant);
        await Assert.That(persistedRuns).IsEqualTo(0L);
        await Assert.That(persistedReceipts).IsEqualTo(0L);
        await Assert.That(persistedTimers).IsEqualTo(0L);
        await Assert.That(persistedCursors).IsEqualTo(0L);
    }

    /// <summary>
    /// Verifies compact staged-dispatch serialization and recovery round-trips preserve JSON <c>null</c>
    /// (never <c>JsonValueKind.Undefined</c>) for <c>"r":"s"</c> state-reference dispatches and preserve
    /// <c>NeedsProgramInputReconstruction</c> across grant-payload serialization (M14, m1_server).
    /// </summary>
    [Test]
    public async Task StagedDispatchRecoveryRoundTripMatrixPreservesNullStateAndProgramFlags()
    {
        using var nullDoc = JsonDocument.Parse("null");
        JsonElement nullElement = nullDoc.RootElement.Clone();
        var nullStateEnvelope = new StateEnvelopeV1
        {
            SchemaId = PayloadSchemaId,
            SchemaVersion = 1,
            Digest = ServerStepStore.ComputePrefixedSha256(nullElement),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = null,
        };
        var baseIntent = new StagedDispatchIntentV1
        {
            JobName = "work",
            JobVersion = 1,
            OperationKey = "op-null",
            RequestSchemaId = PayloadSchemaId,
            DeadlineUtc = "9000-01-01T00:00:00.000Z",
            Request = nullElement,
        };

        var stateRef = ServerWorkflowRuntime.BuildStagedDispatchEnvelope(
            baseIntent,
            nullStateEnvelope,
            nullElement,
            isPortableProgram: false);
        await Assert.That(stateRef is StagedDispatchEnvelope.ReconstructibleFromCheckpoint).IsTrue();
        string stateRefJson = stateRef.ToStoredJson();
        await Assert.That(stateRefJson.Contains("\"r\":\"s\"", StringComparison.Ordinal)).IsTrue();

        var restoredNullState = ServerWorkflowRuntime.DeserializeStoredStagedDispatch(
            stateRefJson,
            statePayload: null,
            out bool needsProgramForNullState);
        await Assert.That(needsProgramForNullState).IsFalse();
        await Assert.That(restoredNullState).IsNotNull();
        await Assert.That(restoredNullState!.Request).IsTypeOf<JsonElement>();
        await Assert.That(((JsonElement)restoredNullState.Request!).ValueKind).IsEqualTo(JsonValueKind.Null);

        JsonElement projectedRequest = JsonSerializer.SerializeToElement(new { count = 7 });
        var projectedIntent = baseIntent with { OperationKey = "op-prog", Request = projectedRequest };
        var programRef = ServerWorkflowRuntime.BuildStagedDispatchEnvelope(
            projectedIntent,
            nullStateEnvelope,
            nullElement,
            isPortableProgram: true);
        await Assert.That(programRef is StagedDispatchEnvelope.ReconstructibleFromCheckpoint).IsTrue();
        string programRefJson = programRef.ToStoredJson();
        await Assert.That(programRefJson.Contains("\"r\":\"p\"", StringComparison.Ordinal)).IsTrue();

        var restoredProgram = ServerWorkflowRuntime.DeserializeStoredStagedDispatch(
            programRefJson,
            statePayload: null,
            out bool needsProgramForProgramRef);
        await Assert.That(needsProgramForProgramRef).IsTrue();
        await Assert.That(restoredProgram).IsNotNull();
        await Assert.That(restoredProgram!.OperationKey).IsEqualTo("op-prog");

        var explicitEnv = ServerWorkflowRuntime.BuildStagedDispatchEnvelope(
            projectedIntent,
            nullStateEnvelope,
            nullElement,
            isPortableProgram: false);
        await Assert.That(explicitEnv is StagedDispatchEnvelope.ExplicitPayload).IsTrue();
        string explicitJson = explicitEnv.ToStoredJson();
        var restoredExplicit = ServerWorkflowRuntime.DeserializeStoredStagedDispatch(
            explicitJson,
            statePayload: null,
            out bool needsProgramForExplicit);
        await Assert.That(needsProgramForExplicit).IsFalse();
        await Assert.That(restoredExplicit).IsNotNull();
        await Assert.That(((JsonElement)restoredExplicit!.Request!).GetProperty("count").GetInt32()).IsEqualTo(7);
    }

    private static async Task RecordWalPairAsync(int runs, long server, long embedded, long staged)
    {
        if (Environment.GetEnvironmentVariable("BIFROST_EVIDENCE") is not { Length: > 0 } output)
        {
            return;
        }

        Directory.CreateDirectory(output);
        await File.WriteAllTextAsync(Path.Combine(output, "staged-dispatch-wal.csv"),
            FormattableString.Invariant($"runs,server_bytes,embedded_bytes,max_staged_bytes\n{runs},{server},{embedded},{staged}\n"));
    }

    private static string CreateIncompressiblePayload(int targetBytes, int seed)
    {
        int rawLen = (targetBytes * 3) / 4;
        byte[] raw = new byte[rawLen];
        new Random(seed).NextBytes(raw);
        return Convert.ToBase64String(raw);
    }

    private static StateEnvelopeV1 MakePayloadStateEnvelope(JsonElement payload) =>
        new()
        {
            SchemaId = PayloadSchemaId,
            SchemaVersion = 1,
            Digest = ServerStepStore.ComputePrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };

    private static HandlerJobContractV1 PayloadContract() =>
        new()
        {
            JobName = "work",
            JobVersion = 1,
            RequestSchemaId = PayloadSchemaId,
            RequestSchemaDigest = PayloadShapeDigest,
            ResultSchemaId = PayloadSchemaId,
            ResultSchemaDigest = PayloadShapeDigest,
        };

    private static CompiledService PayloadProgram(string workflows)
    {
        string json = $$$$"""
            {"formatVersion":4,"serviceKey":"waltest",
             "schemas":[{"id":"{{{{PayloadSchemaId}}}}","digest":"{{{{PayloadShapeDigest}}}}","shape":{{{{PayloadShape}}}}}],
             "pools":[{"key":"main","ordering":"FirstInFirstOut","capacity":8,"perTenantConcurrency":8,"minimumCapacity":1,"maximumCapacity":8}],
             "jobs":[{"key":{"name":"work","version":1},"pool":"main","inputSchema":"{{{{PayloadSchemaId}}}}","resultSchema":"{{{{PayloadSchemaId}}}}","recovery":"Idempotent","receiptRetention":"PT86400S","handler":"waltest.work"}],
             "workflows":[{{{{workflows}}}}],
             "schedules":[],"requiredCapabilities":[],"roleContracts":[],"imports":[]}
            """;
        var compilation = ServiceCompiler.CompileJson(json);
        return compilation.IsSuccess && compilation.Service is { } service
            ? service
            : throw new InvalidOperationException("Payload program failed to compile: " + string.Join("; ", compilation.Diagnostics.Select(static d => $"{d.Code} {d.Message}")));
    }

    private static string PayloadDispatch(string key, string success, string requestExpr) =>
        $$$$"""
        {"kind":"Dispatch","key":"{{{{key}}}}","dispatch":{"job":{"name":"work","version":1},"request":{{{{requestExpr}}}},
         "operation":{"kind":"text","parts":[{"kind":"literal","value":{"type":"string","value":"{{{{key}}}}-"}},{"kind":"unary","op":"integer-to-string","operand":{{{{Field("count")}}}}}]},
         "deadline":{"kind":"literal","value":{"type":"instant","value":"9000-01-01T00:00:00.000Z"}}},
         "routes":[{"kind":"Success","label":"success","target":"{{{{success}}}}","expression":{{{{Result()}}}}},
                   {"kind":"Failure","label":"failure","target":"finish","expression":{{{{Field()}}}}},
                   {"kind":"Cancelled","label":"cancelled","target":"finish","expression":{{{{Field()}}}}},
                   {"kind":"Superseded","label":"superseded","target":"finish","expression":{{{{Field()}}}}},
                   {"kind":"ReviewRequired","label":"review","expression":{{{{Field()}}}}}]}
        """;

    private static string PayloadChainFlow() =>
        $$$$"""
        {"key":{"name":"payload-chain","version":1},"stateSchema":"{{{{PayloadSchemaId}}}}","entry":"one","steps":[
         {{{{PayloadDispatch("one", "two", Field())}}}},
         {{{{PayloadDispatch("two", "three", Field())}}}},
         {{{{PayloadDispatch("three", "finish", Field())}}}},
         {"kind":"End","key":"finish"}]}
        """;

    private static string ProjectedPayloadChainFlow()
    {
        string bumpRequest = SetCount(Add(Field("count"), Integer(100)));
        return $$$$"""
            {"key":{"name":"projected-chain","version":1},"stateSchema":"{{{{PayloadSchemaId}}}}","entry":"one","steps":[
             {{{{PayloadDispatch("one", "two", bumpRequest)}}}},
             {{{{PayloadDispatch("two", "three", bumpRequest)}}}},
             {{{{PayloadDispatch("three", "finish", bumpRequest)}}}},
             {"kind":"End","key":"finish"}]}
            """;
    }

    private static ServerWorkflowStartRequest PayloadStart(string workflowName, string scope, string payload) =>
        new()
        {
            WorkflowName = workflowName,
            WorkflowVersion = 1,
            Scope = scope,
            InitialState = MakePayloadStateEnvelope(JsonSerializer.SerializeToElement(new { count = 0, payload })),
        };

    private static async Task<ServerWorkflowSnapshot> RunPayloadThreeStepsAsync(
        ServerWorkflowRuntime runtime,
        string scope,
        string payload)
    {
        await runtime.StartWorkflowAsync(PortableTenant, PayloadStart("payload-chain", scope, payload));
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        return (await runtime.AttachWorkflowAsync(PortableTenant, "payload-chain", 1, scope, attach.Token))!;
    }

    private static async Task<long> MaxStagedDispatchBytesAsync(string connectionString)
    {
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT COALESCE(MAX(octet_length(staged_dispatch::text)), 0)::bigint
            FROM bifrost_server.workflow_checkpoint
            WHERE staged_dispatch IS NOT NULL
            """,
            scope.Connection);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync());
    }

    private static async Task ExpireActiveStepLeasesAsync(string connectionString)
    {
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource);
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET lease_expires_at = clock_timestamp() - interval '5 minutes'
            WHERE tenant = $1 AND status = 'Running'
            """,
            scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(PortableTenant);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<string> ReadCurrentWalLsnAsync(string connectionString)
    {
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource);
        await using var cmd = new NpgsqlCommand("SELECT pg_current_wal_lsn()::text", scope.Connection);
        return (string)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task<long> ReadWalBytesSinceAsync(string connectionString, string startLsn)
    {
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource);
        await using var cmd = new NpgsqlCommand("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1::pg_lsn)::bigint", scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(startLsn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync());
    }

    private static async Task ExecuteEmbeddedEquivalentThreeStepRunsAsync(string connectionString, string[] payloads)
    {
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        const string compactEmbeddedStaged = """{"c":"00000000-0000-0000-0000-000000000001","i":"00000000-0000-0000-0000-000000000002","k":"op","u":"9000-01-01T00:00:00.000Z"}""";

        for (int i = 0; i < payloads.Length; i++)
        {
            Guid runId = Guid.CreateVersion7();
            string scope = $"wal-emb-{i}";
            string s0 = JsonSerializer.Serialize(new { schemaId = PayloadSchemaId, schemaVersion = 1, payload = new { count = 0, payload = payloads[i] } });
            string s1 = JsonSerializer.Serialize(new { schemaId = PayloadSchemaId, schemaVersion = 1, payload = new { count = 1, payload = payloads[i] } });
            string s2 = JsonSerializer.Serialize(new { schemaId = PayloadSchemaId, schemaVersion = 1, payload = new { count = 2, payload = payloads[i] } });
            string s3 = JsonSerializer.Serialize(new { schemaId = PayloadSchemaId, schemaVersion = 1, payload = new { count = 3, payload = payloads[i] } });

            await CommitEmbeddedFloorStepAsync(dataSource, runId, scope, rev: 1, "Running", "one", s0, compactEmbeddedStaged, isInsert: true);
            await CommitEmbeddedFloorStepAsync(dataSource, runId, scope, rev: 2, "Running", "two", s1, compactEmbeddedStaged, isInsert: false);
            await CommitEmbeddedFloorStepAsync(dataSource, runId, scope, rev: 3, "Running", "three", s2, compactEmbeddedStaged, isInsert: false);
            await CommitEmbeddedFloorStepAsync(dataSource, runId, scope, rev: 4, "Succeeded", null, s3, null, isInsert: false);
        }
    }

    private static async Task CommitEmbeddedFloorStepAsync(
        NpgsqlDataSource dataSource,
        Guid runId,
        string scope,
        int rev,
        string status,
        string? nodeKey,
        string stateJson,
        string? stagedJson,
        bool isInsert)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        await using var tx = await connScope.BeginRepeatableAttemptAsync();
        if (isInsert)
        {
            await using var insertRun = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_run
                    (run_id, tenant, workflow_name, workflow_version, scope, deployment_id, graph_digest,
                     generation, revision, status, current_node, current_effect_scope, staged_dispatch,
                     service_schema, started_at, updated_at)
                VALUES ($1, $2, 'payload-chain', 1, $3, 'embedded-floor', 'digest',
                        1, $4, $5, $6, 'eff', $7::jsonb, 'waltest', clock_timestamp(), clock_timestamp())
                """,
                connScope.Connection,
                tx.Transaction);
            PgParamBuilder.For(insertRun.Parameters)
                .Uuid(runId)
                .Text(PortableTenant)
                .Text(scope)
                .Int(rev)
                .Text(status)
                .Text(nodeKey)
                .Jsonb(stagedJson);
            await insertRun.ExecuteNonQueryAsync();
        }
        else
        {
            await using var updateRun = new NpgsqlCommand(
                """
                UPDATE bifrost_server.workflow_run
                SET revision = $2, status = $3, current_node = $4, staged_dispatch = $5::jsonb, updated_at = clock_timestamp()
                WHERE run_id = $1
                """,
                connScope.Connection,
                tx.Transaction);
            PgParamBuilder.For(updateRun.Parameters)
                .Uuid(runId)
                .Int(rev)
                .Text(status)
                .Text(nodeKey)
                .Jsonb(stagedJson);
            await updateRun.ExecuteNonQueryAsync();
        }

        await using var insertCp = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES ($1, $2, 1, $3, 'eff', $4::jsonb, '{}'::jsonb, $5::jsonb, clock_timestamp())
            """,
            connScope.Connection,
            tx.Transaction);
        PgParamBuilder.For(insertCp.Parameters)
            .Uuid(runId)
            .Int(rev)
            .Text(nodeKey)
            .Jsonb(stateJson)
            .Jsonb(stagedJson);
        await insertCp.ExecuteNonQueryAsync();

        await FencedCommit.CommitAsync(tx);
    }
}
