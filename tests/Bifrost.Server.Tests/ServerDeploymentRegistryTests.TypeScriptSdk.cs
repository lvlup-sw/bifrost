// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.TypeScriptSdk.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Security.Claims;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The TypeScript SDK (DR-13, task 5.8) against the handler protocol of the C# SDK and against a real server. The
/// worker and the client run in Node from <c>contracts/sdk/test/fixtures/host.mjs</c>, on the built package. A run
/// without Node or without the built SDK fails: it does not skip.
/// </summary>
public sealed partial class ServerDeploymentRegistryTests
{
    private const string ClientFlow = "client-flow";
    private const string ClientAuthScheme = "SdkBearer";
    private const string ProgramPolicy = "sdk.publish";

    private static readonly JsonSerializerOptions NodeOptions = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    /// <summary>
    /// The C# worker and the TypeScript worker answer every handler-protocol case of the shared case file in the same
    /// way. The broken control is a C# worker whose memo job ignores the memo snapshot: it fails the replay case, so
    /// the cases can tell the two behaviours apart. A server-signed request (HMAC, with a key id) is accepted by the
    /// TypeScript worker, and an unsigned one is refused.
    /// </summary>
    [Test]
    public async Task TheTypeScriptAndCSharpWorkersPassTheSameHandlerProtocolCases()
    {
        using var cases = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(SdkDirectory(), "test", "fixtures", "worker-protocol", "cases.json")));
        var contracts = cases.RootElement.GetProperty("contracts").Deserialize<HandlerJobContractV1[]>(WireOptions)!;
        await using var csharp = await StartSdkWorkerAsync("cs-cases", registry => RegisterCaseJobs(registry, contracts, replayMemos: true));
        await using var broken = await StartSdkWorkerAsync("cs-cases-broken", registry => RegisterCaseJobs(registry, contracts, replayMemos: false));
        await using var typescript = await NodeProcess.StartWorkerAsync(new { Jobs = "cases", DeploymentName = "ts-cases" });

        using var csharpHttp = CreateHttp2Client(csharp.BaseUri, "tenant-cases");
        using var typescriptHttp = CreateHttp2Client(typescript.Url, "tenant-cases");
        using var brokenHttp = CreateHttp2Client(broken.BaseUri, "tenant-cases");
        var attempt = cases.RootElement.GetProperty("attempt");
        int checkedCases = 0;
        foreach (var entry in cases.RootElement.GetProperty("cases").EnumerateArray())
        {
            string name = entry.GetProperty("name").GetString()!;
            var csharpAnswer = await ExchangeAsync(csharpHttp, entry, attempt);
            var typescriptAnswer = await ExchangeAsync(typescriptHttp, entry, attempt);
            string? csharpFailure = CheckCase(entry, csharpAnswer);
            string? typescriptFailure = CheckCase(entry, typescriptAnswer) is { } failure
                ? failure + " " + typescript.ErrorText
                : null;
            await Assert.That(csharpFailure).IsNull().Because($"C# worker, case '{name}'");
            await Assert.That(typescriptFailure).IsNull().Because($"TypeScript worker, case '{name}'");
            if (entry.TryGetProperty("compareResultBytes", out var compare) && compare.GetBoolean())
            {
                await Assert.That(ResultBytes(csharpAnswer).AsSpan().SequenceEqual(ResultBytes(typescriptAnswer))).IsTrue();
            }

            checkedCases++;
        }

        await Assert.That(checkedCases).IsGreaterThanOrEqualTo(19);
        var replay = cases.RootElement.GetProperty("cases").EnumerateArray().Single(entry => entry.GetProperty("name").GetString()!.StartsWith("a memo in the snapshot", StringComparison.Ordinal));
        await Assert.That(CheckCase(replay, await ExchangeAsync(brokenHttp, replay, attempt))).IsNotNull();

        byte[] key = Enumerable.Repeat((byte)7, 32).ToArray();
        await using var signed = await NodeProcess.StartWorkerAsync(new { Jobs = "cases", DeploymentName = "ts-signed", SigningKeyHex = Convert.ToHexStringLower(key), SigningKeyId = "k1" });
        using var signedHttp = CreateHttp2Client(signed.Url, "tenant-cases");
        using var unsigned = await signedHttp.GetAsync("/bifrost/v1/discovery");
        await Assert.That(unsigned.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);
        long seconds = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        using var signedRequest = new HttpRequestMessage(HttpMethod.Get, "/bifrost/v1/discovery") { Version = HttpVersion.Version20, VersionPolicy = HttpVersionPolicy.RequestVersionExact };
        signedRequest.Headers.Add(BifrostHandlerTransportSecurity.TimestampHeaderName, seconds.ToString(CultureInfo.InvariantCulture));
        signedRequest.Headers.Add(BifrostHandlerTransportSecurity.SignatureHeaderName, BifrostHandlerTransportSecurity.ComputeSignature(key, seconds, "GET", "/bifrost/v1/discovery", []));
        signedRequest.Headers.Add(BifrostHandlerTransportSecurity.KeyIdHeaderName, "k1");
        using var accepted = await signedHttp.SendAsync(signedRequest);
        await Assert.That(accepted.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var manifest = JsonSerializer.Deserialize<HandlerDiscoveryManifestV1>(await accepted.Content.ReadAsStringAsync(), WireOptions)!;
        await Assert.That(manifest.Capabilities!).DoesNotContain("reusable-step-session.v1");
    }

    /// <summary>
    /// A C# coordinator routes the "ship" step of three runs to a TypeScript worker by its job contract. The worker
    /// registered itself through the TypeScript client. All three attempts run on one reusable session stream. The
    /// control is the same worker with sessions turned off: the server then opens one stream for each attempt.
    /// </summary>
    [Test]
    public async Task TheTypeScriptWorkerRunsStepsOfARealServerOnOneReusableSession()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var coordinator = await StartCoordinatorAsync("ts-session-coordinator", RoutedFlowEvaluator(ChargeJob));
        await using var server = await StartServerHostAsync(db.ConnectionString);
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        foreach (bool sessions in new[] { true, false })
        {
            string tenant = sessions ? "tenant-ts-sessions" : "tenant-ts-streams";
            await registry.RegisterDeploymentAsync(tenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-coordinator", BaseUri = coordinator.BaseUri });
            await using var shipper = await NodeProcess.StartWorkerAsync(new
            {
                Behaviour = "echo",
                ServerUrl = server.BaseUri.ToString(),
                Sessions = sessions,
                Register = new { Tenant = tenant, DeploymentId = "dep-ts-shipper" },
            });
            var registered = await shipper.WaitForAsync(static e => Event(e) == "registered");
            await Assert.That(registered.GetProperty("status").GetProperty("deploymentId").GetString()).IsEqualTo("dep-ts-shipper");

            for (int run = 1; run <= 3; run++)
            {
                var settled = await StartAndSettleAsync(runtime, tenant, "routed-flow", $"run-{run}");
                await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            }

            await shipper.WaitForCountAsync(static e => Event(e) == "attempt", 3);
            var counters = shipper.Events.Where(static e => Event(e) == "attempt").Select(static e => e.GetProperty("counters")).ToList();
            await Assert.That(counters.Count).IsEqualTo(3);
            var last = counters[^1];
            if (sessions)
            {
                await Assert.That(last.GetProperty("sessionStreams").GetInt32()).IsEqualTo(1);
                await Assert.That(last.GetProperty("sessionAttempts").GetInt32()).IsEqualTo(3);
                await Assert.That(last.GetProperty("executeStreams").GetInt32()).IsEqualTo(0);
            }
            else
            {
                await Assert.That(last.GetProperty("sessionStreams").GetInt32()).IsEqualTo(0);
                await Assert.That(last.GetProperty("executeStreams").GetInt32()).IsEqualTo(3);
            }
        }
    }

    /// <summary>
    /// A session stream of a TypeScript worker has a maximum age, and a context of an ended attempt delivers nothing
    /// (DR-15, task 5.3). Two runs share the first stream. Then the session clock of the server reaches the maximum
    /// age, and the server closes that stream at its command boundary and opens a new one, which the next two runs
    /// share. In each attempt after the first, the handler sends a heartbeat through the context of the attempt before
    /// it, and the worker refuses it with <c>AttemptEndedError</c>.
    /// </summary>
    /// <remarks>Broken control, run by hand: with no age check the four runs share one stream.</remarks>
    [Test]
    public async Task ATypeScriptSessionStreamHasAMaximumAgeAndAnEndedAttemptSendsNothing()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var coordinator = await StartCoordinatorAsync("ts-aging-coordinator", RoutedFlowEvaluator(ChargeJob));
        await using var server = await StartServerHostAsync(db.ConnectionString);
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var executor = server.App.Services.GetRequiredService<HttpStepExecutor>();
        var clock = new SteppedMonotonicClock();
        executor.SessionClock = clock;
        const string Tenant = "tenant-ts-aging";
        await registry.RegisterDeploymentAsync(Tenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-coordinator", BaseUri = coordinator.BaseUri });
        await using var shipper = await NodeProcess.StartWorkerAsync(new
        {
            Behaviour = "stale-heartbeat",
            ServerUrl = server.BaseUri.ToString(),
            Register = new { Tenant, DeploymentId = "dep-ts-aging" },
        });
        await shipper.WaitForAsync(static e => Event(e) == "registered");

        for (int run = 1; run <= 4; run++)
        {
            if (run == 3)
            {
                clock.Advance(executor.StepSessionMaxAge);
            }

            var settled = await StartAndSettleAsync(runtime, Tenant, "routed-flow", $"aging-{run}");
            await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        }

        await shipper.WaitForCountAsync(static e => Event(e) == "attempt", 4);
        await shipper.WaitForCountAsync(static e => Event(e) == "stale", 3);
        var counters = shipper.Events.Where(static e => Event(e) == "attempt").Select(static e => e.GetProperty("counters")).ToList();
        await Assert.That(counters.Count).IsEqualTo(4);
        await Assert.That(counters[1].GetProperty("sessionStreams").GetInt32()).IsEqualTo(1);
        await Assert.That(counters[2].GetProperty("sessionStreams").GetInt32()).IsEqualTo(2).Because(Describe(shipper));
        await Assert.That(counters[3].GetProperty("sessionStreams").GetInt32()).IsEqualTo(2);
        await Assert.That(counters[3].GetProperty("sessionAttempts").GetInt32()).IsEqualTo(4);
        var stale = shipper.Events.Where(static e => Event(e) == "stale").Select(static e => e.GetProperty("outcome").GetString()).ToList();
        await Assert.That(stale).IsEquivalentTo(new string?[] { "AttemptEndedError", "AttemptEndedError", "AttemptEndedError" });
    }

    /// <summary>
    /// Memo replay and effect permits on a real server. The first attempt computes a memo and performs an effect, then
    /// fails. The retry replays the memo from its snapshot and gets the recorded observation of the effect, so neither
    /// runs again and both values are equal. A second run whose effect fails is recorded as uncertain: the server holds
    /// the run in review, so the effect does not run again.
    /// </summary>
    [Test]
    public async Task MemoReplayAndEffectPermitsHoldForATypeScriptWorkerOnARealServer()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var coordinator = await StartCoordinatorAsync("ts-memo-coordinator", RoutedFlowEvaluator(ChargeJob));
        await using var server = await StartServerHostAsync(db.ConnectionString);
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        const string Tenant = "tenant-ts-memo";
        await registry.RegisterDeploymentAsync(Tenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-coordinator", BaseUri = coordinator.BaseUri });
        await using (var shipper = await NodeProcess.StartWorkerAsync(new { Behaviour = "memo-effect", ServerUrl = server.BaseUri.ToString() }))
        {
            await registry.RegisterDeploymentAsync(Tenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-ts-shipper", BaseUri = shipper.Url });
            var settled = await StartAndSettleAsync(runtime, Tenant, "routed-flow", "memo-run");
            await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(Describe(shipper));
            await shipper.WaitForCountAsync(static e => Event(e) == "attempt", 2);
            await shipper.WaitForCountAsync(static e => Event(e) == "values", 2);
            await Assert.That(shipper.Count("attempt")).IsEqualTo(2);
            await Assert.That(shipper.Count("memo-computed")).IsEqualTo(1);
            await Assert.That(shipper.Count("effect-performed")).IsEqualTo(1);
            var values = shipper.Events.Where(static e => Event(e) == "values").ToList();
            await Assert.That(values.Count).IsEqualTo(2);
            await Assert.That(values[1].GetProperty("charge").GetString()).IsEqualTo(values[0].GetProperty("charge").GetString());
            await Assert.That(values[1].GetProperty("receipt").GetRawText()).IsEqualTo(values[0].GetProperty("receipt").GetRawText());
        }

        const string Uncertain = "tenant-ts-uncertain";
        await registry.RegisterDeploymentAsync(Uncertain, new ServerRegisterDeploymentRequest { DeploymentId = "dep-coordinator", BaseUri = coordinator.BaseUri });
        await using (var shipper = await NodeProcess.StartWorkerAsync(new { Behaviour = "effect-uncertain", ServerUrl = server.BaseUri.ToString() }))
        {
            await registry.RegisterDeploymentAsync(Uncertain, new ServerRegisterDeploymentRequest { DeploymentId = "dep-ts-shipper", BaseUri = shipper.Url });
            var settled = await StartAndSettleAsync(runtime, Uncertain, "routed-flow", "uncertain-run");
            await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired).Because(Describe(shipper));
            await shipper.WaitForCountAsync(static e => Event(e) == "attempt", 1);
            await shipper.WaitForCountAsync(static e => Event(e) == "effect-performed", 1);
            await Assert.That(shipper.Count("attempt")).IsEqualTo(1);
            await Assert.That(shipper.Count("effect-performed")).IsEqualTo(1);
        }
    }

    /// <summary>
    /// An operator pause resets the stream of a running TypeScript attempt. The handler sees its signal abort with
    /// <c>AttemptCancelledError</c>, the worker writes no result, and the run is paused.
    /// </summary>
    [Test]
    public async Task ACancelledStepAbortsTheTypeScriptHandlerOnARealServer()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var coordinator = await StartCoordinatorAsync("ts-cancel-coordinator", RoutedFlowEvaluator(ChargeJob));
        await using var server = await StartServerHostAsync(db.ConnectionString);
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        const string Tenant = "tenant-ts-cancel";
        await registry.RegisterDeploymentAsync(Tenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-coordinator", BaseUri = coordinator.BaseUri });
        await using var shipper = await NodeProcess.StartWorkerAsync(new { Behaviour = "hold", ServerUrl = server.BaseUri.ToString() });
        await registry.RegisterDeploymentAsync(Tenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-ts-shipper", BaseUri = shipper.Url });

        _ = await runtime.StartWorkflowAsync(Tenant, new ServerWorkflowStartRequest { WorkflowName = "routed-flow", WorkflowVersion = 1, Scope = "cancel-run", InitialState = OrderState("start") });
        _ = await shipper.WaitForAsync(static e => Event(e) == "attempt");
        await Assert.ThrowsAsync<KeyNotFoundException>(async () =>
            await runtime.PauseWorkflowAsync(Tenant, "routed-flow", 1, "absent-run"));
        await Assert.That(shipper.Events.Any(static item => Event(item) == "aborted")).IsFalse();
        var paused = await runtime.PauseWorkflowAsync(Tenant, "routed-flow", 1, "cancel-run", new ServerWorkflowPauseRequest { WorkflowName = "routed-flow", Scope = "cancel-run", Reason = "cancel the TypeScript step" });
        var aborted = await shipper.WaitForAsync(static e => Event(e) == "aborted");

        await Assert.That(aborted.GetProperty("reason").GetString()).IsEqualTo("AttemptCancelledError");
        await Assert.That(paused.Status).IsEqualTo(ServerWorkflowRunStatus.Paused);
        var queried = await runtime.QueryWorkflowStateAsync(Tenant, "routed-flow", 1, "cancel-run");
        await Assert.That(queried!.Status).IsEqualTo(ServerWorkflowRunStatus.Paused);
    }

    /// <summary>
    /// The deadline that the server gives a step (the end of the step lease) reaches the TypeScript handler, and the
    /// worker stops the attempt at that time, also when the handler ignores its signal. The late result of the handler
    /// is not committed: the server grants a new attempt with a later deadline and the run does not succeed. The
    /// control is the same handler on a server whose lease outlasts it: the run succeeds with no abort.
    /// </summary>
    [Test]
    public async Task TheDeadlineOfAStepStopsTheTypeScriptAttemptOnARealServer()
    {
        foreach (bool shortLease in new[] { true, false })
        {
            await ProcessShortLeaseAsync(shortLease);
        }

        static async ValueTask ProcessShortLeaseAsync(bool shortLease)
        {
            await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
            var lease = shortLease ? TimeSpan.FromSeconds(2) : TimeSpan.FromSeconds(30);
            await using var coordinator = await StartCoordinatorAsync($"ts-deadline-{shortLease}", RoutedFlowEvaluator(ChargeJob));
            await using var server = await StartServerHostAsync(db.ConnectionString, lease);
            var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
            var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            await using var shipper = await NodeProcess.StartWorkerAsync(new { Behaviour = "hold-ignore", ServerUrl = server.BaseUri.ToString() });
            const string Tenant = "tenant-ts-deadline";
            await registry.RegisterDeploymentAsync(Tenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-coordinator", BaseUri = coordinator.BaseUri });
            await registry.RegisterDeploymentAsync(Tenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-ts-shipper", BaseUri = shipper.Url });

            if (shortLease)
            {
                _ = await runtime.StartWorkflowAsync(Tenant, new ServerWorkflowStartRequest { WorkflowName = "routed-flow", WorkflowVersion = 1, Scope = "deadline-run", InitialState = OrderState("start") });
                var aborted = await shipper.WaitForAsync(static e => Event(e) == "aborted");
                var first = shipper.Events.First(static e => Event(e) == "attempt");
                var deadline = DateTimeOffset.Parse(first.GetProperty("deadline").GetString()!, CultureInfo.InvariantCulture);
                var arrived = DateTimeOffset.Parse(first.GetProperty("at").GetString()!, CultureInfo.InvariantCulture);
                var abortedAt = DateTimeOffset.Parse(aborted.GetProperty("at").GetString()!, CultureInfo.InvariantCulture);
                await Assert.That(aborted.GetProperty("reason").GetString()).IsEqualTo("DeadlineExceededError").Because(Describe(shipper));
                await Assert.That(aborted.GetProperty("attempt").GetInt32()).IsEqualTo(1);
                await Assert.That(deadline - arrived).IsLessThanOrEqualTo(lease);
                await Assert.That(abortedAt).IsGreaterThanOrEqualTo(deadline);
                await Assert.That(abortedAt - deadline).IsLessThan(TimeSpan.FromMilliseconds(500));
                _ = await shipper.WaitForAsync(static e => Event(e) == "late-finish");
                var second = await shipper.WaitForAsync(static e => Event(e) == "attempt" && e.GetProperty("attempt").GetInt32() == 2);
                await Assert.That(DateTimeOffset.Parse(second.GetProperty("deadline").GetString()!, CultureInfo.InvariantCulture)).IsGreaterThan(deadline);
                var after = await runtime.QueryWorkflowStateAsync(Tenant, "routed-flow", 1, "deadline-run");
                await Assert.That(after!.Status).IsNotEqualTo(ServerWorkflowRunStatus.Succeeded).Because(Describe(shipper));
            }
            else
            {
                var settled = await StartAndSettleAsync(runtime, Tenant, "routed-flow", "deadline-run");
                await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(Describe(shipper));
                await shipper.WaitForCountAsync(static e => Event(e) == "late-finish", 1);
                await Assert.That(shipper.Count("aborted")).IsEqualTo(0);
                await Assert.That(shipper.Count("late-finish")).IsEqualTo(1);
            }
        }
    }

    /// <summary>
    /// The TypeScript client against a real server: it publishes a program that the TypeScript SDK authored and
    /// activates it, starts a run, decides its approval and signals it, each twice. Each repeat with the same delivery
    /// key returns the first result: the same digest, activation, run, receipt and state. The control is the same
    /// decision id with another outcome, which is a conflict.
    /// </summary>
    [Test]
    public async Task TheTypeScriptClientPublishesActivatesStartsSignalsAndApproves()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var server = await StartClientHostAsync(db.ConnectionString);
        await using var coordinator = await StartSdkWorkerAsync("ts-client-coordinator", registry => registry
            .AddPortableServiceJson(BuildClientFlowJson())
            .AddWorkflowEvaluator(ClientFlow, 1, "orders.state", 1, ClientFlowEvaluator));
        const string Tenant = "tenant-ts-client";
        var registry = server.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        await registry.RegisterDeploymentAsync(Tenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-client-coordinator", BaseUri = coordinator.BaseUri });
        string url = server.BaseUri.ToString();
        string bearer = $"{Tenant}|operator-1|programs.publish,orders.approve";

        var published = await NodeProcess.RunClientAsync(new { Op = "publish", Url = url, BearerToken = bearer, Program = "minimal" });
        var republished = await NodeProcess.RunClientAsync(new { Op = "publish", Url = url, BearerToken = bearer, Program = "minimal" });
        await Assert.That(Disposition(published)).IsEqualTo("Committed");
        await Assert.That(Disposition(republished)).IsEqualTo("Duplicate");
        string digest = published.GetProperty("ok").GetProperty("digest").GetString()!;
        await Assert.That(republished.GetProperty("ok").GetProperty("digest").GetString()).IsEqualTo(digest);

        var activate = new { Op = "activate", Url = url, BearerToken = bearer, Request = new { ServiceSchema = "minimal", ServiceKey = "minimal", Digest = digest } };
        var activated = await NodeProcess.RunClientAsync(activate);
        var reactivated = await NodeProcess.RunClientAsync(activate);
        await Assert.That(activated.GetProperty("ok").GetProperty("digest").GetString()).IsEqualTo(digest);
        await Assert.That(reactivated.GetProperty("ok").GetProperty("activationId").GetString())
            .IsEqualTo(activated.GetProperty("ok").GetProperty("activationId").GetString());

        var initialState = OrderState("start");
        var start = new
        {
            Op = "start",
            Url = url,
            BearerToken = bearer,
            Request = new { WorkflowName = ClientFlow, WorkflowVersion = 1, Scope = "client-run", OperationKey = "op-client-run", InitialState = JsonSerializer.SerializeToElement(initialState, WireOptions) },
        };
        var started = await NodeProcess.RunClientAsync(start);
        var restarted = await NodeProcess.RunClientAsync(start);
        string runId = started.GetProperty("ok").GetProperty("runId").GetString()!;
        await Assert.That(restarted.GetProperty("ok").GetProperty("runId").GetString()).IsEqualTo(runId);
        await Assert.That(started.GetProperty("ok").GetProperty("currentNode").GetString()).IsEqualTo("approve");
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1", Tenant)).IsEqualTo(1L);

        Guid approvalId = await PendingApprovalAsync(db.ConnectionString, Tenant, "client-run");
        string decisionId = Guid.NewGuid().ToString("D");
        var decide = new { Op = "decide", Url = url, BearerToken = bearer, ApprovalId = approvalId.ToString("D"), Request = new { DecisionId = decisionId, Outcome = "Approved" } };
        var decided = await NodeProcess.RunClientAsync(decide);
        var redecided = await NodeProcess.RunClientAsync(decide);
        await Assert.That(Disposition(decided)).IsEqualTo("Committed");
        await Assert.That(Disposition(redecided)).IsEqualTo("Duplicate");
        await Assert.That(redecided.GetProperty("ok").GetProperty("generation").GetInt64()).IsEqualTo(decided.GetProperty("ok").GetProperty("generation").GetInt64());
        var changed = await NodeProcess.RunClientAsync(new { Op = "decide", Url = url, BearerToken = bearer, ApprovalId = approvalId.ToString("D"), Request = new { DecisionId = decisionId, Outcome = "Rejected" } });
        await Assert.That(changed.GetProperty("error").GetProperty("status").GetInt32()).IsEqualTo(409);

        var signal = new { Op = "signal", Url = url, BearerToken = bearer, Request = new { WorkflowName = ClientFlow, WorkflowVersion = 1, Scope = "client-run", SignalName = "paid", DeduplicationId = "paid-1", Payload = new { amount = 10 } } };
        var signalled = await NodeProcess.RunClientAsync(signal);
        var resignalled = await NodeProcess.RunClientAsync(signal);
        await Assert.That(signalled.GetProperty("ok").GetProperty("runId").GetString()).IsEqualTo(runId);
        await Assert.That(resignalled.GetProperty("ok").GetProperty("runId").GetString()).IsEqualTo(runId);
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_signal WHERE tenant = $1", Tenant)).IsEqualTo(1L);

        var attached = await NodeProcess.RunClientAsync(new { Op = "attach", Url = url, BearerToken = bearer, WorkflowName = ClientFlow, WorkflowVersion = 1, Scope = "client-run" });
        await Assert.That(attached.GetProperty("ok").GetProperty("status").GetString()).IsEqualTo("Succeeded");
    }

    private static string Describe(NodeProcess node) => string.Join(" ", node.Events.Select(static e => e.GetRawText()));

    private static string Event(JsonElement e) => e.TryGetProperty("event", out var name) ? name.GetString() ?? string.Empty : string.Empty;

    private static string? Disposition(JsonElement result) =>
        result.TryGetProperty("ok", out var ok) ? ok.GetProperty("disposition").GetString() : result.GetRawText();

    private static byte[] ResultBytes(CaseAnswer answer)
    {
        foreach (string line in answer.Text.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            using var frame = JsonDocument.Parse(line);
            if (frame.RootElement.TryGetProperty("result", out var result))
            {
                return Encoding.UTF8.GetBytes(result.GetRawText());
            }
        }

        throw new InvalidOperationException("Worker returned no result.");
    }

    private static string SdkDirectory()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_QUALIFICATION_SDK_DIRECTORY") is { Length: > 0 } installed)
        {
            return File.Exists(Path.Combine(installed, "dist", "index.js")) && File.Exists(Path.Combine(installed, "test", "fixtures", "host.mjs"))
                ? Path.GetFullPath(installed) : throw new InvalidOperationException("Missing installed SDK or protocol fixtures.");
        }

        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
        {
            directory = directory.Parent;
        }

        string sdk = Path.Combine(directory?.FullName ?? throw new InvalidOperationException("The repository root was not found."), "contracts", "sdk");
        return File.Exists(Path.Combine(sdk, "dist", "index.js"))
            ? sdk
            : throw new InvalidOperationException("The TypeScript SDK is not built. Run 'npm ci && npm run build' in contracts/ and in contracts/sdk/ first: a case that does not run is a failure.");
    }

    private static void RegisterCaseJobs(BifrostHandlerRegistry registry, HandlerJobContractV1[] contracts, bool replayMemos)
    {
        foreach (var contract in contracts)
        {
            registry.AddJobContract(contract);
        }

        registry
            .AddRawJobHandler("echo", 1, static (context, input, _) =>
                ValueTask.FromResult(input.ValueKind == JsonValueKind.Object && input.TryGetProperty("identity", out var identity) &&
                    identity.ValueKind == JsonValueKind.True
                    ? JsonSerializer.SerializeToElement(new
                    {
                        context.InvocationId,
                        context.WorkId,
                        context.EffectScope,
                        context.Generation,
                        context.Attempt,
                        context.OperationKey,
                        Input = input,
                    }, NodeOptions)
                    : input), "echo.request", "echo.result")
            .AddRawJobHandler("fail", 1, static (_, _, _) => throw new InvalidOperationException("The case job fails."), "fail.request", "fail.result")
            .AddRawJobHandler(
                "yield",
                1,
                static (context, _, _) =>
                {
                    context.YieldUntil(new DateTimeOffset(2100, 1, 1, 0, 0, 0, TimeSpan.Zero), "later");
                    return default;
                },
                "yield.request",
                "yield.result")
            .AddRawJobHandler(
                "memo",
                1,
                async (context, _, cancellationToken) =>
                {
                    string value = replayMemos
                        ? await context.RunAsync("sub", static _ => ValueTask.FromResult("computed"), cancellationToken: cancellationToken)
                        : "computed";
                    return JsonSerializer.SerializeToElement(new { value }, WireOptions);
                },
                "memo.request",
                "memo.result");
    }

    private static async Task<CaseAnswer> ExchangeAsync(HttpClient http, JsonElement entry, JsonElement attempt)
    {
        string method = entry.GetProperty("method").GetString()!;
        using var request = new HttpRequestMessage(new HttpMethod(method), entry.GetProperty("path").GetString())
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        string? body = entry.TryGetProperty("raw", out var raw)
            ? raw.GetString()
            : entry.TryGetProperty("lines", out var lines)
                ? string.Concat(lines.EnumerateArray().Select(line => CaseAttempt(attempt, line) + "\n"))
                : entry.TryGetProperty("with", out var with) ? CaseAttempt(attempt, with) : null;
        if (body is not null)
        {
            request.Content = new StringContent(body, Encoding.UTF8, "application/json");
        }

        try
        {
            using var response = await http.SendAsync(request);
            string text = await response.Content.ReadAsStringAsync();
            return new CaseAnswer((int)response.StatusCode, text);
        }
        catch (HttpRequestException error)
        {
            return new CaseAnswer(-1, error.ToString());
        }
    }

    private static string CaseAttempt(JsonElement attempt, JsonElement overrides)
    {
        if (overrides.TryGetProperty("$replace", out var replacement))
        {
            return replacement.GetRawText();
        }

        var merged = JsonNode.Parse(attempt.GetRawText())!.AsObject();
        foreach (var member in overrides.EnumerateObject())
        {
            merged[member.Name] = JsonNode.Parse(member.Value.GetRawText());
        }

        return merged.ToJsonString();
    }

    private static string? CheckFrameMembers(JsonObject frame, JsonElement expected, int index)
    {
        foreach (var member in expected.EnumerateObject())
        {
            bool equal = member.Name.EndsWith("AtUtc", StringComparison.Ordinal)
                ? DateTimeOffset.Parse(frame[member.Name]!.GetValue<string>(), CultureInfo.InvariantCulture) == DateTimeOffset.Parse(member.Value.GetString()!, CultureInfo.InvariantCulture)
                : JsonNode.DeepEquals(frame[member.Name], JsonNode.Parse(member.Value.GetRawText()));
            if (!equal)
            {
                return $"frame {index} member {member.Name} is {frame[member.Name]?.ToJsonString() ?? "absent"}, expected {member.Value.GetRawText()}";
            }
        }

        return null;
    }

    private static string? CheckCase(JsonElement entry, CaseAnswer answer)
    {
        var expect = entry.GetProperty("expect");
        int status = expect.GetProperty("status").GetInt32();
        if (answer.Status != status)
        {
            return $"status {answer.Status}, expected {status}: {answer.Text}";
        }

        if (expect.TryGetProperty("frames", out var expectedFrames))
        {
            var frames = answer.Text.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                .Where(static line => line.StartsWith('{'))
                .Select(static line => JsonNode.Parse(line)!.AsObject())
                .Where(static frame => frame["kind"]?.GetValue<string>() != "heartbeat")
                .ToList();
            if (frames.Count != expectedFrames.GetArrayLength())
            {
                return $"{frames.Count} frames, expected {expectedFrames.GetArrayLength()}: {answer.Text}";
            }

            int index = 0;
            foreach (var expected in expectedFrames.EnumerateArray())
            {
                if (CheckFrameMembers(frames[index], expected, index) is { } mismatch)
                {
                    return mismatch;
                }

                index++;
            }
        }

        if (!expect.TryGetProperty("jobs", out var jobs))
        {
            return null;
        }

        var manifest = JsonNode.Parse(answer.Text)!.AsObject();
        if (!JsonNode.DeepEquals(manifest["jobs"], JsonNode.Parse(jobs.GetRawText())))
        {
            return $"jobs {manifest["jobs"]?.ToJsonString()}, expected {jobs.GetRawText()}";
        }

        var capabilities = manifest["capabilities"]!.AsArray().Select(static c => c!.GetValue<string>()).ToHashSet(StringComparer.Ordinal);
        var missing = expect.GetProperty("capabilities").EnumerateArray().Select(static c => c.GetString()!).Where(c => !capabilities.Contains(c)).ToList();
        if (missing.Count > 0)
        {
            return "missing capabilities " + string.Join(", ", missing);
        }

        if (manifest["jobContracts"]!.AsArray().Count != expect.GetProperty("jobContracts").GetInt32())
        {
            return "job contracts differ";
        }

        return null;
    }

    private static async Task<RunningApp> StartCoordinatorAsync(
        string deploymentName,
        Func<BindingEvaluateItemV1, CancellationToken, ValueTask<BindingEvaluateResultV1>> evaluator) =>
        await StartSdkWorkerAsync(deploymentName, registry => registry
            .AddPortableServiceJson(BuildRoutedServiceJson())
            .AddJobContract(Contract(ChargeJob, "charge"))
            .AddJobContract(Contract(ShipJob, "ship"))
            .AddRawJobHandler(ChargeJob, 1, static (_, input, _) => ValueTask.FromResult(input))
            .AddWorkflowEvaluator("routed-flow", 1, "orders.state", 1, evaluator));

    private static async Task<ServerWorkflowSnapshot> StartAndSettleAsync(ServerWorkflowRuntime runtime, string tenant, string workflow, string scope)
    {
        _ = await runtime.StartWorkflowAsync(tenant, new ServerWorkflowStartRequest
        {
            WorkflowName = workflow,
            WorkflowVersion = 1,
            Scope = scope,
            DeploymentId = "dep-coordinator",
            InitialState = OrderState("start"),
        });
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        try
        {
            var settled = await runtime.AttachWorkflowAsync(tenant, workflow, 1, scope, attach.Token);
            return settled ?? throw new InvalidOperationException($"The run {scope} of {tenant} was not found.");
        }
        catch (OperationCanceledException) when (attach.IsCancellationRequested)
        {
            var current = await runtime.QueryWorkflowStateAsync(tenant, workflow, 1, scope);
            throw new TimeoutException($"The run {scope} of {tenant} did not settle: {current?.Status} at {current?.CurrentNode}.");
        }
    }

    private static ValueTask<BindingEvaluateResultV1> ClientFlowEvaluator(BindingEvaluateItemV1 item, CancellationToken cancellationToken)
    {
        int revision = item.ExpectedRunRevision ?? 0;
        (string? next, string stage) = item.EvaluateKind switch
        {
            BindingEvaluateKindV1.WorkflowStart => ("approve", "pending"),
            BindingEvaluateKindV1.ApprovalDecided => ("await-pay", "approved"),
            BindingEvaluateKindV1.SignalDelivered => ((string?)null, "paid"),
            _ => (null, "unknown"),
        };
        return ValueTask.FromResult(new BindingEvaluateResultV1
        {
            ItemId = item.ItemId,
            Succeeded = stage != "unknown",
            Continuation = stage == "unknown"
                ? null
                : new SpeculativeContinuationV1
                {
                    ExpectedRunRevision = revision,
                    NextState = OrderState(stage),
                    NextNode = next,
                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                },
        });
    }

    /// <summary>The graph of the client test: an approval, then a signal, then the end.</summary>
    private static string BuildClientFlowJson()
    {
        var compilation = ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "orders-client",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey(ClientFlow, 1),
                    "orders.state",
                    "approve",
                    [
                        new NodeDefinition(
                            "approve",
                            NodeKind.Approval,
                            [
                                new EdgeDefinition(EdgeKind.Approved, "approved", "await-pay"),
                                new EdgeDefinition(EdgeKind.Rejected, "rejected", "done"),
                            ],
                            ApprovalGrant: "orders.approve"),
                        new NodeDefinition(
                            "await-pay",
                            NodeKind.Signal,
                            [
                                new EdgeDefinition(
                                    EdgeKind.Signaled,
                                    "signaled",
                                    "done",
                                    new BindingReference("orders.on-paid", ["orders.state", "orders.payment"], "orders.state")),
                                new EdgeDefinition(EdgeKind.TimedOut, "timed-out", "done"),
                            ],
                            Timeout: TimeSpan.FromMinutes(5))
                        {
                            Signal = new SignalDefinition("paid", "orders.payment"),
                        },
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
            ? service.PortableJson
            : throw new InvalidOperationException("The client service did not compile: " + string.Join("; ", compilation.Diagnostics.Select(static d => $"{d.Code} {d.Path} {d.Message}")));
    }

    private static async Task<RunningApp> StartServerHostAsync(string connectionString, TimeSpan stepLease)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(static kestrel => kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2));
        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultPoolCapacity = 32;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
            opts.StepLeaseDuration = stepLease;
        });
        var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task<RunningApp> StartClientHostAsync(
        string connectionString, Action<BifrostServerOptions>? configure = null, Action<IServiceCollection>? addServices = null)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(static kestrel => kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2));
        builder.Services
            .AddAuthentication(ClientAuthScheme)
            .AddScheme<AuthenticationSchemeOptions, SdkBearerAuthHandler>(ClientAuthScheme, static _ => { });
        builder.Services.AddAuthorization(static authorization =>
            authorization.AddPolicy(ProgramPolicy, static policy => policy.RequireClaim("grant", "programs.publish")));
        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.TenantClaimType = "bifrost:tenant";
            opts.ProgramAuthorizationPolicy = ProgramPolicy;
            opts.DefaultPoolCapacity = 16;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
            configure?.Invoke(opts);
        });

        addServices?.Invoke(builder.Services);
        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task<Guid> PendingApprovalAsync(string connectionString, string tenant, string scope)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var read = new NpgsqlCommand(
            "SELECT approval_id FROM bifrost_server.workflow_approval WHERE tenant = $1 AND scope = $2 AND status = 'Pending'", connection);
        PgParamBuilder.For(read.Parameters)
            .Text(tenant)
            .Text(scope);
        return (Guid)(await read.ExecuteScalarAsync() ?? throw new InvalidOperationException("The run has no pending approval."));
    }

    private static async Task<long> CountAsync(string connectionString, string sql, string tenant)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var count = new NpgsqlCommand(sql, connection);
        PgParamBuilder.For(count.Parameters).Text(tenant);
        return (long)(await count.ExecuteScalarAsync())!;
    }

    private sealed record CaseAnswer(int Status, string Text);

    /// <summary>A Node process that runs <c>host.mjs</c>. Its standard output is one JSON event per line.</summary>
    private sealed class NodeProcess : IAsyncDisposable
    {
        private readonly Process process;
        private readonly List<JsonElement> events = [];
        private readonly SemaphoreSlim changed = new(0);
        private readonly StringBuilder errors = new();

        private NodeProcess(Process process)
        {
            this.process = process;
        }

        public Uri Url { get; private set; } = null!;

        public IReadOnlyList<JsonElement> Events
        {
            get
            {
                lock (this.events)
                {
                    return [.. this.events];
                }
            }
        }

        public static async Task<NodeProcess> StartWorkerAsync(object options, string? searchPath = null)
        {
            var node = new NodeProcess(Start("worker", options, searchPath));
            try
            {
                node.process.OutputDataReceived += (_, line) => node.Receive(line.Data);
                node.process.ErrorDataReceived += (_, line) =>
                {
                    ProcessErrors(node, line);
                };
                node.process.BeginOutputReadLine();
                node.process.BeginErrorReadLine();
                var listening = await node.WaitForAsync(static e => Event(e) == "listening");
                string url = listening.GetProperty("url").GetString()
                    ?? throw new InvalidOperationException("Node worker listening event lacked a url.");
                node.Url = new Uri(url);
                return node;
            }
            catch
            {
                await node.TerminateAndDisposeAsync();
                throw;
            }

            static void ProcessErrors(NodeProcess node, DataReceivedEventArgs line)
            {
                lock (node.errors)
                {
                    node.errors.AppendLine(line.Data);
                }
            }
        }

        public static async Task<JsonElement> RunClientAsync(object command) => (await RunToExitAsync("client", command, searchPath: null)).Result;

        /// <summary>Runs one Node process to its exit and reads its last line.</summary>
        /// <param name="mode">The mode of <c>host.mjs</c>.</param>
        /// <param name="command">The command.</param>
        /// <param name="searchPath">The directories in which to find Node, or null for <c>PATH</c>.</param>
        /// <returns>The last line and the exit code.</returns>
        public static async Task<(JsonElement Result, int ExitCode)> RunToExitAsync(string mode, object command, string? searchPath)
        {
            using var process = Start(mode, command, searchPath);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            try
            {
                string output = await process.StandardOutput.ReadToEndAsync(timeout.Token);
                string error = await process.StandardError.ReadToEndAsync(timeout.Token);
                await process.WaitForExitAsync(timeout.Token);
                string? last = output.Split('\n', StringSplitOptions.RemoveEmptyEntries).LastOrDefault();
                return last is null
                    ? throw new InvalidOperationException($"The Node {mode} wrote nothing (exit {process.ExitCode}): {error}")
                    : (JsonDocument.Parse(last).RootElement.Clone(), process.ExitCode);
            }
            catch
            {
                await KillAndWaitAsync(process);
                throw;
            }
        }

        /// <summary>
        /// Finds the Node executable in a list of directories. A missing Node is a failure of the case, never a skip.
        /// </summary>
        /// <param name="searchPath">The directories, separated as in <c>PATH</c>, or null for <c>PATH</c>.</param>
        /// <returns>The full path of Node.</returns>
        /// <exception cref="InvalidOperationException">No directory holds Node.</exception>
        public static string FindNode(string? searchPath)
        {
            string names = searchPath ?? Environment.GetEnvironmentVariable("PATH") ?? string.Empty;
            foreach (string directory in names.Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries))
            {
                string candidate = Path.Combine(directory, OperatingSystem.IsWindows() ? "node.exe" : "node");
                if (File.Exists(candidate))
                {
                    return candidate;
                }
            }

            throw new InvalidOperationException("The TypeScript SDK cases need Node 22 or 24 on PATH: a case that does not run is a failure.");
        }

        public string ErrorText => this.Errors();

        public int Count(string name) => this.Events.Count(e => Event(e) == name);

        public async Task WaitForCountAsync(Func<JsonElement, bool> match, int expectedCount)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            while (true)
            {
                if (this.Events.Count(match) >= expectedCount)
                {
                    return;
                }

                if (this.process.HasExited)
                {
                    throw new InvalidOperationException($"The Node worker exited with {this.process.ExitCode}: {this.Errors()}");
                }

                try
                {
                    await this.changed.WaitAsync(TimeSpan.FromMilliseconds(250), timeout.Token);
                }
                catch (OperationCanceledException)
                {
                    HandleOperationCanceledException(expectedCount);
                }
            }

            void HandleOperationCanceledException(int expectedCount)
            {
                throw new TimeoutException($"Timed out waiting for {expectedCount} matching events from the Node worker. Events: {string.Join(" ", this.Events.Select(static e => e.GetRawText()))} Errors: {this.Errors()}");
            }
        }

        public async Task<JsonElement> WaitForAsync(Func<JsonElement, bool> match)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            while (true)
            {
                var found = this.Events.FirstOrDefault(match);
                if (found.ValueKind != JsonValueKind.Undefined)
                {
                    return found;
                }

                if (this.process.HasExited)
                {
                    throw new InvalidOperationException($"The Node worker exited with {this.process.ExitCode}: {this.Errors()}");
                }

                try
                {
                    await this.changed.WaitAsync(TimeSpan.FromMilliseconds(250), timeout.Token);
                }
                catch (OperationCanceledException)
                {
                    HandleOperationCanceledException();
                }
            }

            void HandleOperationCanceledException()
            {
                throw new TimeoutException($"No matching event from the Node worker. Events: {string.Join(" ", this.Events.Select(static e => e.GetRawText()))} Errors: {this.Errors()}");
            }
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                this.process.StandardInput.Close();
                using var exit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                await this.process.WaitForExitAsync(exit.Token);
            }
            catch (OperationCanceledException)
            {
                await KillAndWaitAsync(this.process);
            }
            finally
            {
                this.process.Dispose();
                this.changed.Dispose();
            }
        }

        private async ValueTask TerminateAndDisposeAsync()
        {
            try
            {
                await KillAndWaitAsync(this.process);
            }
            finally
            {
                this.process.Dispose();
                this.changed.Dispose();
            }
        }

        private static async Task KillAndWaitAsync(Process process)
        {
            try
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                }

                using var killWait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                await process.WaitForExitAsync(killWait.Token);
            }
            catch (InvalidOperationException)
            {
            }
            catch (OperationCanceledException)
            {
            }
        }

        private static Process Start(string mode, object options, string? searchPath = null)
        {
            var start = new ProcessStartInfo(FindNode(searchPath))
            {
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                WorkingDirectory = SdkDirectory(),
            };
            start.ArgumentList.Add(Path.Combine(SdkDirectory(), "test", "fixtures", "host.mjs"));
            start.ArgumentList.Add(mode);
            start.ArgumentList.Add(JsonSerializer.Serialize(options, NodeOptions));
            try
            {
                return Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Node did not start.");
            }
            catch (System.ComponentModel.Win32Exception missing)
            {
                throw new InvalidOperationException("The TypeScript SDK cases need Node 22 or 24 on PATH: a case that does not run is a failure.", missing);
            }
        }

        private void Receive(string? line)
        {
            if (string.IsNullOrWhiteSpace(line) || !line.StartsWith('{'))
            {
                return;
            }

            var element = JsonDocument.Parse(line).RootElement.Clone();
            lock (this.events)
            {
                this.events.Add(element);
            }

            this.changed.Release();
        }

        private string Errors()
        {
            lock (this.errors)
            {
                return this.errors.ToString();
            }
        }
    }

    /// <summary>A test scheme: the bearer token is <c>tenant|actor|grant,grant</c>.</summary>
    private sealed class SdkBearerAuthHandler(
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
                return Task.FromResult(AuthenticateResult.Fail("Malformed test bearer token."));
            }

            var claims = new List<Claim>
            {
                new(ClaimTypes.NameIdentifier, parts[1]),
                new(ClaimTypes.Name, parts[1]),
                new("bifrost:tenant", parts[0]),
            };
            claims.AddRange(parts[2].Split(',', StringSplitOptions.RemoveEmptyEntries).Select(static grant => new Claim("grant", grant)));
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(new ClaimsIdentity(claims, ClientAuthScheme)), ClientAuthScheme)));
        }
    }
}
