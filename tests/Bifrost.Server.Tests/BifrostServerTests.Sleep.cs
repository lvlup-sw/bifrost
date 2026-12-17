// =============================================================================
// <copyright file="BifrostServerTests.Sleep.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

public sealed partial class BifrostServerTests
{
    [Test]
    public async Task ServerExecutesStartSleepDispatchAndChainedSleepWakeAcrossHostRestartOverHttp2()
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        int sleepWakeEvaluations = 0;
        int stepExecutions = 0;

        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                var results = new List<BindingEvaluateResultV1>(batch.Items.Count);
                foreach (var item in batch.Items)
                {
                    if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                    {
                        var startedState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "warmup-sleeping", value = 10 }, WireOptions));
                        results.Add(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = 0,
                                NextState = startedState,
                                NextNode = "warmup-sleep",
                                SleepDurationMs = 70,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }
                    else if (item.EvaluateKind == BindingEvaluateKindV1.SleepWake)
                    {
                        Interlocked.Increment(ref sleepWakeEvaluations);
                        if (string.Equals(item.CurrentNode, "warmup-sleep", StringComparison.Ordinal))
                        {
                            var postWarmup = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "dispatching", value = 15 }, WireOptions));
                            results.Add(new BindingEvaluateResultV1
                            {
                                ItemId = item.ItemId,
                                Succeeded = true,
                                Continuation = new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = item.ExpectedRunRevision ?? 1,
                                    NextState = postWarmup,
                                    NextNode = "compute",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = new StagedDispatchIntentV1
                                    {
                                        JobName = "compute-order",
                                        JobVersion = 1,
                                        Request = new { input = 15 },
                                        RequestSchemaId = "orders.compute",
                                        OperationKey = "op-compute-" + Guid.NewGuid().ToString("N"),
                                        DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                    },
                                },
                            });
                        }
                        else if (string.Equals(item.CurrentNode, "cooldown-sleep", StringComparison.Ordinal))
                        {
                            var postCooldown = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "final-sleeping", value = 55 }, WireOptions));
                            results.Add(new BindingEvaluateResultV1
                            {
                                ItemId = item.ItemId,
                                Succeeded = true,
                                Continuation = new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = item.ExpectedRunRevision ?? 3,
                                    NextState = postCooldown,
                                    NextNode = "final-sleep",
                                    SleepDurationMs = 60,
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                },
                            });
                        }
                        else
                        {
                            var finalState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "settled", value = 58 }, WireOptions));
                            results.Add(new BindingEvaluateResultV1
                            {
                                ItemId = item.ItemId,
                                Succeeded = true,
                                Continuation = new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = item.ExpectedRunRevision ?? 4,
                                    NextState = finalState,
                                    NextNode = null,
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                },
                            });
                        }
                    }
                }

                return Results.Json(
                    new BindingEvaluateBatchResponseV1
                    {
                        ProtocolVersion = "1.0",
                        Results = results,
                    },
                    WireOptions);
            });

            endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                Interlocked.Increment(ref stepExecutions);
                var req = (await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                http.Response.StatusCode = StatusCodes.Status200OK;
                http.Response.ContentType = "application/x-ndjson";

                var computedPayload = JsonSerializer.SerializeToElement(new { stage = "cooldown-sleeping", value = 55 }, WireOptions);
                var nextState = MakeStateEnvelope(computedPayload);
                await WriteNdjsonFrameAsync(
                    http.Response,
                    new StepCompletedFrameV1
                    {
                        Outcome = StepAttemptOutcomeKindV1.Succeeded,
                        Result = computedPayload,
                        ResultSchemaId = "orders.compute",
                        ResultDigest = ServerStepStore.ComputePrefixedSha256(computedPayload),
                        SpeculativeContinuation = new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = req.ContinuationContext!.ExpectedRunRevision,
                            NextState = nextState,
                            NextNode = "cooldown-sleep",
                            SleepDurationMs = 700,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        },
                    },
                    http.RequestAborted);
            });
        });

        string tenant = "tenant-server-sleep";
        string scope = "order-sleep-ha-1";
        await using (var server1 = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri))
        {
            var runtime1 = server1.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            await runtime1.InitializeAsync();
            runtime1.RegisterWorkflowRoute("default", new string('a', 64), "sleep-order-wf", 1);

            var started = await runtime1.StartWorkflowAsync(
                tenant,
                new ServerWorkflowStartRequest
                {
                    WorkflowName = "sleep-order-wf",
                    WorkflowVersion = 1,
                    Scope = scope,
                    OperationKey = "start-sleep-ha-1",
                    InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { orderId = 42 }, WireOptions)),
                });
            await Assert.That(started.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
            await Assert.That(started.CurrentNode).IsEqualTo("warmup-sleep");

            using var waitCts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            await using var probeConn = new NpgsqlConnection(db.ConnectionString);
            await probeConn.OpenAsync(waitCts.Token);
            while (true)
            {
                waitCts.Token.ThrowIfCancellationRequested();
                await using var cmd = new NpgsqlCommand(
                    """
                    SELECT wr.current_node
                    FROM bifrost_server.workflow_run AS wr
                    JOIN bifrost_server.workflow_queue AS wq
                      ON wq.tenant = wr.tenant
                     AND wq.workflow_name = wr.workflow_name
                     AND wq.workflow_version = wr.workflow_version
                     AND wq.scope = wr.scope
                    WHERE wr.tenant = $1
                      AND wr.workflow_name = 'sleep-order-wf'
                      AND wr.workflow_version = 1
                      AND wr.scope = $2
                      AND wr.status = 'Waiting'
                      AND wq.queue_kind = 2
                    """,
                    probeConn);
                cmd.Parameters.AddWithValue(tenant);
                cmd.Parameters.AddWithValue(scope);
                if (await cmd.ExecuteScalarAsync(waitCts.Token) is string node &&
                    string.Equals(node, "cooldown-sleep", StringComparison.Ordinal))
                {
                    break;
                }

                await Task.Delay(15, waitCts.Token);
            }
        }

        await using (var server2 = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri))
        {
            var runtime2 = server2.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            runtime2.RegisterWorkflowRoute("default", new string('a', 64), "sleep-order-wf", 1);

            using var attachCts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
            await runtime2.RecoverInFlightWorkflowsAsync(CancellationToken.None);
            var settled = await runtime2.AttachWorkflowAsync(tenant, "sleep-order-wf", 1, scope, attachCts.Token);

            await Assert.That(settled).IsNotNull();
            await Assert.That(settled!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(settled.CurrentNode).IsNull();
            var finalJson = (JsonElement)settled.State.Payload!;
            await Assert.That(finalJson.GetProperty("stage").GetString()).IsEqualTo("settled");
            await Assert.That(finalJson.GetProperty("value").GetInt32()).IsEqualTo(58);
            await Assert.That(Volatile.Read(ref stepExecutions)).IsEqualTo(1);
            await Assert.That(Volatile.Read(ref sleepWakeEvaluations)).IsEqualTo(3);

            await using var verifyConn = new NpgsqlConnection(db.ConnectionString);
            await verifyConn.OpenAsync(attachCts.Token);
            await using var qCmd = new NpgsqlCommand("SELECT count(*) FROM bifrost_server.workflow_queue", verifyConn);
            long remainingQueue = (long)(await qCmd.ExecuteScalarAsync(attachCts.Token))!;
            await Assert.That(remainingQueue).IsEqualTo(0L);
        }
    }
}
