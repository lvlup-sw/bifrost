// =============================================================================
// <copyright file="ServerOperatorVerbsAndAwakeablesTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Threading.Channels;
using Bifrost.Client;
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

[Bifrost.Conventions.LockWaitTimingControl]
public sealed class ServerOperatorVerbsAndAwakeablesTests
{
    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
    };

    [Test]
    public async Task PauseCancelsInFlightStreamBuffersSignalsAndResumeOnNewDeploymentUpcastsState()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        string serviceJson = BuildPortableServiceJson("migrate-flow", ["work", "await-confirm"]);

        var v1StepEntered = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var v1StreamCancelled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        string? capturedEffectScope = null;
        int v2ObservedSchemaVersion = 0;
        string? v2ObservedCurrency = null;

        await using var workerV1 = await StartSdkWorkerAsync("migrate-v1", registry =>
        {
            registry
                .AddPortableServiceJson(serviceJson)
                .AddWorkflowEvaluator("migrate-flow", 1, "migrate.state", 1, (item, _) =>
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
                                NextNode = "work",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = new StagedDispatchIntentV1
                                {
                                    JobName = "long-work",
                                    JobVersion = 1,
                                    Request = new { amount = 100 },
                                    RequestSchemaId = "migrate.req",
                                    OperationKey = "op-migrate-work-1",
                                    DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                },
                            },
                        });
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                })
                .AddRawJobHandler("long-work", 1, async (ctx, _, ct) =>
                {
                    capturedEffectScope = ctx.EffectScope;
                    v1StepEntered.TrySetResult(ctx.LeaseToken);
                    try
                    {
                        await Task.Delay(TimeSpan.FromSeconds(30), ct);
                    }
                    catch (OperationCanceledException)
                    {
                        v1StreamCancelled.TrySetResult(true);
                        throw;
                    }

                    return JsonSerializer.SerializeToElement(new { ok = true }, WireOptions);
                });
        });

        await using var workerV2 = await StartSdkWorkerAsync("migrate-v2", registry =>
        {
            registry
                .AddPortableServiceJson(serviceJson)
                .AddUpcaster(new MigrateV1ToV2Upcaster())
                .AddWorkflowEvaluator("migrate-flow", 1, "migrate.state", 2, (item, _) =>
                {
                    if (item.EvaluateKind == BindingEvaluateKindV1.UpcastAndPrepare)
                    {
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 1,
                                NextState = item.CurrentState ?? throw new InvalidOperationException("Expected non-null value."),
                                NextNode = "work",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = new StagedDispatchIntentV1
                                {
                                    JobName = "long-work",
                                    JobVersion = 1,
                                    Request = (item.CurrentState ?? throw new InvalidOperationException("Expected non-null value.")).Payload,
                                    RequestSchemaId = "migrate.req.v2",
                                    OperationKey = "op-migrate-work-1",
                                    DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                },
                            },
                        });
                    }

                    if (item.EvaluateKind == BindingEvaluateKindV1.SignalDelivered)
                    {
                        var finishedState = MakeEnvelope(
                            "migrate.state",
                            2,
                            JsonSerializer.SerializeToElement(new { amount = 100, currency = "EUR", confirmed = true }, WireOptions));
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 2,
                                NextState = finishedState,
                                NextNode = null,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                })
                .AddRawJobHandler("long-work", 1, (ctx, input, _) =>
                {
                    v2ObservedSchemaVersion = (ctx.ContinuationContext ?? throw new InvalidOperationException("Expected non-null value.")).CurrentState.SchemaVersion;
                    v2ObservedCurrency = input.GetProperty("currency").GetString();
                    ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = ctx.ContinuationContext.ExpectedRunRevision,
                        NextState = ctx.ContinuationContext.CurrentState,
                        NextNode = "await-confirm",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                    });
                    return ValueTask.FromResult(JsonSerializer.SerializeToElement(new { done = true }, WireOptions));
                });
        });

        await using var server = await StartServerHostAsync(db.ConnectionString);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);
        workerV1.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = server.BaseUri;
        workerV2.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = server.BaseUri;

        using var http = CreateHttp2Client(server.BaseUri, "tenant-op");
        var bifrostClient = new BifrostClient(http);

        var reg1 = await http.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = "dep-op-v1",
                BaseUri = workerV1.BaseUri,
                StateSchemaVersions = new Dictionary<string, int>(StringComparer.Ordinal) { ["migrate.state"] = 1 },
            }));
        await Assert.That(reg1.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var reg2 = await http.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = "dep-op-v2",
                BaseUri = workerV2.BaseUri,
                StateSchemaVersions = new Dictionary<string, int>(StringComparer.Ordinal) { ["migrate.state"] = 2 },
            }));
        await Assert.That(reg2.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var startResp = await http.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "migrate-flow",
                WorkflowVersion = 1,
                Scope = "run-op-1",
                DeploymentId = "dep-op-v1",
                InitialState = MakeEnvelope("migrate.state", 1, JsonSerializer.SerializeToElement(new { amount = 100 }, WireOptions)),
            }));
        await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        string supersededLeaseToken = await v1StepEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var paused = await bifrostClient.PauseWorkflowAsync(
            "migrate-flow",
            1,
            "run-op-1",
            new ClientWorkflowPauseRequest { ExpectedGeneration = 1, Actor = "ops@company.test", Reason = "migrate to v2" });
        await Assert.That(paused.Status).IsEqualTo("Paused");
        await Assert.That(paused.Generation).IsEqualTo(2);

        bool cancelled = await v1StreamCancelled.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(cancelled).IsTrue();

        var lateMemoResp = await http.PostAsync(
            "/bifrost/v1/memos:write",
            JsonContent(new ServerMemoWriteRequest
            {
                Tenant = "tenant-op",
                EffectScope = TestValue.Required(capturedEffectScope),
                LeaseToken = supersededLeaseToken,
                StepKey = "late-step",
                Value = new { late = true },
            }));
        await Assert.That(lateMemoResp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

        var bufferedSigResp = await http.PostAsync(
            "/bifrost/v1/workflows:signal",
            JsonContent(new ServerWorkflowSignalRequest
            {
                WorkflowName = "migrate-flow",
                WorkflowVersion = 1,
                Scope = "run-op-1",
                SignalName = "confirm",
                DeduplicationId = "sig-while-paused",
                Payload = new { approved = true },
            }));
        await Assert.That(bufferedSigResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var stillPaused = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await bufferedSigResp.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(stillPaused.Status).IsEqualTo(ServerWorkflowRunStatus.Paused);

        var resumed = await bifrostClient.ResumeWorkflowAsync(
            "migrate-flow",
            1,
            "run-op-1",
            new ClientWorkflowResumeRequest
            {
                ExpectedGeneration = 2,
                TargetDeploymentId = "dep-op-v2",
                Actor = "ops@company.test",
                Reason = "upcast v1 -> v2",
            });
        await Assert.That(resumed.Generation).IsEqualTo(3);
        await Assert.That(resumed.DeploymentId).IsEqualTo("dep-op-v2");
        await Assert.That(resumed.State.SchemaVersion).IsEqualTo(2);

        var settledResp = await http.GetAsync("/bifrost/v1/workflows/migrate-flow/1:attach?scope=run-op-1");
        var settled = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await settledResp.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(v2ObservedSchemaVersion).IsEqualTo(2);
        await Assert.That(v2ObservedCurrency).IsEqualTo("EUR");
    }

    [Test]
    public async Task RestartFromStepRestoresSnapshotWithoutUpstreamReplayPreservesApprovalsAndMemosAndFencesAwakeables()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        string serviceJson = BuildPortableServiceJson("four-step-flow", ["step-1", "approval-2", "step-3", "await-awakeable"]);

        int step1Runs = 0;
        int step3LlmMemoSubstepRuns = 0;
        int step3TotalRuns = 0;
        bool failStep3Downstream = true;
        var mintedAwakeables = Channel.CreateUnbounded<Awakeable<WebhookPayload>>();

        await using var worker = await StartSdkWorkerAsync("four-step-worker", registry =>
        {
            registry
                .AddPortableServiceJson(serviceJson)
                .AddWorkflowEvaluator("four-step-flow", 1, "four.state", 1, (item, _) =>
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
                                NextNode = "step-1",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = new StagedDispatchIntentV1
                                {
                                    JobName = "job-step-1",
                                    JobVersion = 1,
                                    Request = new { n = 1 },
                                    RequestSchemaId = "four.req1",
                                    OperationKey = "op-s1",
                                    DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                },
                            },
                        });
                    }

                    if (item.EvaluateKind == BindingEvaluateKindV1.SignalDelivered)
                    {
                        JsonElement arg = WorkflowPayloadToElement(item.Arguments[0]);
                        string signalName = arg.GetProperty("signalName").GetString()!;
                        if (string.Equals(signalName, "manager-approval", StringComparison.Ordinal))
                        {
                            var approvedState = MakeEnvelope(
                                "four.state",
                                1,
                                JsonSerializer.SerializeToElement(new { step1 = true, managerApproved = true }, WireOptions));
                            return ValueTask.FromResult(new BindingEvaluateResultV1
                            {
                                ItemId = item.ItemId,
                                Succeeded = true,
                                Continuation = new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = item.ExpectedRunRevision ?? 2,
                                    NextState = approvedState,
                                    NextNode = "step-3",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = new StagedDispatchIntentV1
                                    {
                                        JobName = "job-step-3",
                                        JobVersion = 1,
                                        Request = new { approved = true },
                                        RequestSchemaId = "four.req3",
                                        OperationKey = "op-s3",
                                        DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                    },
                                },
                            });
                        }

                        var completedState = MakeEnvelope(
                            "four.state",
                            1,
                            JsonSerializer.SerializeToElement(new { step1 = true, managerApproved = true, webhookCompleted = true }, WireOptions));
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 4,
                                NextState = completedState,
                                NextNode = null,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }

                    if (item.EvaluateKind == BindingEvaluateKindV1.FailureOrCompensation)
                    {
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = false,
                            ErrorCode = "Step3DownstreamFailed",
                            ErrorMessage = "Step 3 failed after LLM memo",
                        });
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                })
                .AddRawJobHandler("job-step-1", 1, (ctx, _, _) =>
                {
                    Interlocked.Increment(ref step1Runs);
                    var s1State = MakeEnvelope("four.state", 1, JsonSerializer.SerializeToElement(new { step1 = true, managerApproved = false }, WireOptions));
                    ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = (ctx.ContinuationContext ?? throw new InvalidOperationException("Expected non-null value.")).ExpectedRunRevision,
                        NextState = s1State,
                        NextNode = "approval-2",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                    });
                    return ValueTask.FromResult(JsonSerializer.SerializeToElement(new { s1 = "ok" }, WireOptions));
                })
                .AddRawJobHandler("job-step-3", 1, async (ctx, _, ct) =>
                {
                    Interlocked.Increment(ref step3TotalRuns);
                    string llmSummary = await ctx.RunAsync(
                        "expensive-llm-draft",
                        _ =>
                        {
                            Interlocked.Increment(ref step3LlmMemoSubstepRuns);
                            return ValueTask.FromResult("drafted-contract-v1");
                        },
                        cancellationToken: ct);

                    if (Volatile.Read(ref failStep3Downstream))
                    {
                        throw new InvalidOperationException("Downstream tool bug after LLM draft: " + llmSummary);
                    }

                    var awakeable = await ctx.CreateAwakeableAsync<WebhookPayload>("external-webhook", ct);
                    mintedAwakeables.Writer.TryWrite(awakeable);

                    var s3State = MakeEnvelope(
                        "four.state",
                        1,
                        JsonSerializer.SerializeToElement(new { step1 = true, managerApproved = true, draft = llmSummary }, WireOptions));
                    ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = (ctx.ContinuationContext ?? throw new InvalidOperationException("Expected non-null value.")).ExpectedRunRevision,
                        NextState = s3State,
                        NextNode = "await-awakeable",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                    });
                    return JsonSerializer.SerializeToElement(new { awakeableId = awakeable.Id }, WireOptions);
                });
        });

        await using var server = await StartServerHostAsync(db.ConnectionString);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);
        worker.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = server.BaseUri;

        using var http = CreateHttp2Client(server.BaseUri, "tenant-restart");
        var bifrostClient = new BifrostClient(http);

        var reg = await http.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = "dep-four-v1",
                BaseUri = worker.BaseUri,
            }));
        await Assert.That(reg.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var startResp = await http.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "four-step-flow",
                WorkflowVersion = 1,
                Scope = "run-restart-1",
                InitialState = MakeEnvelope("four.state", 1, JsonSerializer.SerializeToElement(new { init = true }, WireOptions)),
            }));
        await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        ServerWorkflowSnapshot? atApproval = null;
        for (int i = 0; i < 100; i++)
        {
            var q = await http.GetAsync("/bifrost/v1/workflows/four-step-flow/1:query?scope=run-restart-1");
            atApproval = await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(await q.Content.ReadAsStreamAsync(), WireOptions);
            if (atApproval?.CurrentNode == "approval-2" && atApproval.Status == ServerWorkflowRunStatus.Waiting)
            {
                break;
            }

            await Task.Delay(20);
        }

        await Assert.That(atApproval?.CurrentNode).IsEqualTo("approval-2");
        await Assert.That(step1Runs).IsEqualTo(1);

        var approveResp = await http.PostAsync(
            "/bifrost/v1/workflows:signal",
            JsonContent(new ServerWorkflowSignalRequest
            {
                WorkflowName = "four-step-flow",
                WorkflowVersion = 1,
                Scope = "run-restart-1",
                SignalName = "manager-approval",
                DeduplicationId = "approval-gate-1",
                Payload = new { actor = "director" },
            }));
        await Assert.That(approveResp.StatusCode).IsEqualTo(HttpStatusCode.OK);

        var failedAttach = await http.GetAsync("/bifrost/v1/workflows/four-step-flow/1:attach?scope=run-restart-1");
        var failedSnap = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await failedAttach.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(failedSnap.Status).IsEqualTo(ServerWorkflowRunStatus.Failed);
        await Assert.That(step3LlmMemoSubstepRuns).IsEqualTo(1);

        Volatile.Write(ref failStep3Downstream, false);

        var restarted = await bifrostClient.RestartWorkflowAsync(
            "four-step-flow",
            1,
            "run-restart-1",
            new ClientWorkflowRestartRequest
            {
                FromNode = "step-3",
                ClearMemos = false,
                Actor = "ops@company.test",
                Reason = "downstream tool fixed",
            });
        await Assert.That(restarted.Generation).IsEqualTo(2);

        var firstAwakeable = await mintedAwakeables.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(step1Runs).IsEqualTo(1);
        await Assert.That(step3LlmMemoSubstepRuns).IsEqualTo(1);
        await Assert.That(step3TotalRuns).IsEqualTo(5);

        for (int i = 0; i < 100; i++)
        {
            var q = await http.GetAsync("/bifrost/v1/workflows/four-step-flow/1:query?scope=run-restart-1");
            var snap = await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(await q.Content.ReadAsStreamAsync(), WireOptions);
            if (snap?.CurrentNode == "await-awakeable" && snap.Status == ServerWorkflowRunStatus.Waiting)
            {
                break;
            }

            await Task.Delay(20);
        }

        using var forgedHttp = CreateHttp2Client(server.BaseUri, "tenant-restart");
        var forgedResp = await forgedHttp.PostAsync(
            "/bifrost/v1/awakeables:resolve",
            JsonContent(new { awakeableId = firstAwakeable.Id + "tampered", payload = new { txId = "bad" } }));
        await Assert.That(forgedResp.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

        using var wrongTenantHttp = CreateHttp2Client(server.BaseUri, "tenant-intruder");
        var crossTenantResp = await wrongTenantHttp.PostAsync(
            "/bifrost/v1/awakeables:resolve",
            JsonContent(new { awakeableId = firstAwakeable.Id, payload = new { txId = "intruder" } }));
        await Assert.That(crossTenantResp.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        var restartedClearMemos = await bifrostClient.RestartWorkflowAsync(
            "four-step-flow",
            1,
            "run-restart-1",
            new ClientWorkflowRestartRequest
            {
                FromNode = "step-3",
                ClearMemos = true,
                Actor = "ops@company.test",
                Reason = "re-run with fresh memos and new generation",
            });
        await Assert.That(restartedClearMemos.Generation).IsEqualTo(3);

        var secondAwakeable = await mintedAwakeables.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(step1Runs).IsEqualTo(1);
        await Assert.That(step3LlmMemoSubstepRuns).IsEqualTo(2);

        var staleAwakeableResp = await http.PostAsync(
            "/bifrost/v1/awakeables:resolve",
            JsonContent(new { awakeableId = firstAwakeable.Id, payload = new { txId = "stale-gen-2" } }));
        await Assert.That(staleAwakeableResp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

        for (int i = 0; i < 100; i++)
        {
            var q = await http.GetAsync("/bifrost/v1/workflows/four-step-flow/1:query?scope=run-restart-1");
            var snap = await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(await q.Content.ReadAsStreamAsync(), WireOptions);
            if (snap?.CurrentNode == "await-awakeable" && snap.Status == ServerWorkflowRunStatus.Waiting)
            {
                break;
            }

            await Task.Delay(20);
        }

        var resolvedSnap = await bifrostClient.ResolveAwakeableAsync(secondAwakeable.Id, new WebhookPayload("tx-good-3"));
        await Assert.That(resolvedSnap.Status).IsEqualTo("Succeeded");
        await Assert.That(resolvedSnap.Generation).IsEqualTo(3);
        JsonElement finalPayload = WorkflowPayloadToElement(resolvedSnap.State.Payload);
        await Assert.That(finalPayload.GetProperty("managerApproved").GetBoolean()).IsTrue();
        await Assert.That(finalPayload.GetProperty("webhookCompleted").GetBoolean()).IsTrue();
    }

    private static JsonElement WorkflowPayloadToElement(object? raw) =>
        raw is JsonElement elem ? elem : JsonSerializer.SerializeToElement(raw, WireOptions);

    private static string BuildPortableServiceJson(string workflowName, string[] stepNodes)
    {
        var nodes = new List<NodeDefinition>();
        for (int i = 0; i < stepNodes.Length; i++)
        {
            string next = i + 1 < stepNodes.Length ? stepNodes[i + 1] : "done";
            nodes.Add(new NodeDefinition(
                stepNodes[i],
                NodeKind.Step,
                [new EdgeDefinition(EdgeKind.Next, "next", next)],
                Function: new BindingReference($"{workflowName}.fn.{i}", [$"{workflowName}.state"], $"{workflowName}.state")));
        }

        nodes.Add(new NodeDefinition("done", NodeKind.End, []));

        var compiled = ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: workflowName + "-svc",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows: [new WorkflowDefinition(new VersionedKey(workflowName, 1), $"{workflowName}.state", stepNodes[0], [.. nodes])],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        }).Service ?? throw new InvalidOperationException("Expected non-null value.");
        return compiled.PortableJson;
    }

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
        var handler = new SocketsHttpHandler { EnableMultipleHttp2Connections = true };
        var client = new HttpClient(handler, disposeHandler: true)
        {
            BaseAddress = baseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        client.DefaultRequestHeaders.Add("X-Bifrost-Tenant", tenant);
        return client;
    }

    private static async Task<RunningApp> StartSdkWorkerAsync(string deploymentName, Action<BifrostHandlerRegistry> configure)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostHandlerSdk(opts => opts.DeploymentName = deploymentName, configure);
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
            opts.DefaultPoolCapacity = 32;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
        });
        var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private sealed record WebhookPayload(string TxId);

    private sealed class MigrateV1ToV2Upcaster : IWorkflowStateUpcaster
    {
        public string SchemaId => "migrate.state";

        public int FromVersion => 1;

        public int ToVersion => 2;

        public JsonElement Upcast(JsonElement priorState) =>
            JsonSerializer.SerializeToElement(
                new
                {
                    amount = priorState.GetProperty("amount").GetInt32(),
                    currency = "EUR",
                },
                WireOptions);
    }

    private sealed record RunningApp(WebApplication App, Uri BaseUri) : IAsyncDisposable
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
            string dbName = $"bifrost_op_{Guid.NewGuid():N}";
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
