// =============================================================================
// <copyright file="BifrostServerTests.Sleep.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

public sealed partial class BifrostServerTests
{
    [Test]
    [RecoveryCase("Sleeping", CountHost.Server)]
    public async Task ServerExecutesStartSleepDispatchAndChainedSleepWakeAcrossHostRestartOverHttp2()
    {
        string baseConn = ConnectionOrSkip();

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        int sleepWakeEvaluations = 0;
        int stepExecutions = 0;

        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");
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
                var req = (await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");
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
                            ExpectedRunRevision = (req.ContinuationContext ?? throw new InvalidOperationException("Expected non-null value.")).ExpectedRunRevision,
                            NextState = nextState,
                            NextNode = "cooldown-sleep",
                            SleepDurationMs = 600_000,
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
            await WaitVisitGuard.InstallAsync(db.ConnectionString);

            using var waitCts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            bool notified = false;
            await using var listener = await PostgresNotificationSession.ConnectAsync(
                db.ConnectionString,
                ListenForCooldownAsync,
                notification => notified |= notification.Payload == scope,
                cancellationToken: waitCts.Token);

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

            while (!notified)
            {
                await listener.WaitNextAsync(waitCts.Token);
            }

            await using var unsubscribe = new NpgsqlCommand(
                "DROP TRIGGER cooldown_ready ON bifrost_server.workflow_run; DROP FUNCTION notify_cooldown()",
                listener.Connection);
            await unsubscribe.ExecuteNonQueryAsync(waitCts.Token);
            await Assert.That(await WaitVisitGuard.ReadCheckCountAsync(db.ConnectionString)).IsGreaterThanOrEqualTo(2L);
            await WaitVisitGuard.RemoveAsync(db.ConnectionString);
        }

        await using var probeScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
        var probe = probeScope.Connection;
        await using var release = new NpgsqlCommand(
            """
            WITH due AS (
                UPDATE bifrost_server.workflow_timer t SET due_at = clock_timestamp()
                FROM bifrost_server.workflow_run r
                WHERE r.tenant = $1 AND r.scope = $2 AND r.workflow_name = 'sleep-order-wf' AND r.workflow_version = 1
                  AND r.status = 'Waiting' AND r.current_node = 'cooldown-sleep'
                  AND (t.tenant, t.workflow_name, t.workflow_version, t.scope, t.generation, t.revision)
                      = (r.tenant, r.workflow_name, r.workflow_version, r.scope, r.generation, r.revision)
                  AND t.status = 'Pending' AND t.due_at > clock_timestamp()
                RETURNING t.timer_id, t.tenant, t.workflow_name, t.workflow_version, t.scope
            )
            UPDATE bifrost_server.workflow_queue q SET not_before = clock_timestamp()
            FROM due
            WHERE (q.tenant, q.workflow_name, q.workflow_version, q.scope) = (due.tenant, due.workflow_name, due.workflow_version, due.scope)
              AND q.invocation_id = due.timer_id AND q.queue_kind = 2 AND q.not_before > clock_timestamp()
            """,
            probe);
        PgParamBuilder.For(release.Parameters)
            .Text(tenant)
            .Text(scope);
        await Assert.That(await release.ExecuteNonQueryAsync()).IsEqualTo(1);

        await using (var server2 = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri))
        {
            var runtime2 = server2.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            runtime2.RegisterWorkflowRoute("default", new string('a', 64), "sleep-order-wf", 1);

            using var attachCts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
            await runtime2.RecoverInFlightWorkflowsAsync(attachCts.Token);
            var settled = await runtime2.AttachWorkflowAsync(tenant, "sleep-order-wf", 1, scope, attachCts.Token);

            await Assert.That(settled).IsNotNull();
            await Assert.That(settled!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(settled.CurrentNode).IsNull();
            var finalJson = (JsonElement)TestValue.Required(settled.State.Payload);
            await Assert.That(finalJson.GetProperty("stage").GetString()).IsEqualTo("settled");
            await Assert.That(finalJson.GetProperty("value").GetInt32()).IsEqualTo(58);
            await Assert.That(Volatile.Read(ref stepExecutions)).IsEqualTo(1);
            await Assert.That(Volatile.Read(ref sleepWakeEvaluations)).IsEqualTo(3);

            await using var verifyConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, attachCts.Token);
            var verifyConn = verifyConnScope.Connection;
            await using var qCmd = new NpgsqlCommand("SELECT count(*) FROM bifrost_server.workflow_queue", verifyConn);
            long remainingQueue = (long)((await qCmd.ExecuteScalarAsync(attachCts.Token)) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(remainingQueue).IsEqualTo(0L);
        }
    }

    private static async ValueTask ListenForCooldownAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            """
            CREATE FUNCTION notify_cooldown() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_notify('cooldown_ready', NEW.scope);
                RETURN NEW;
            END $$;
            CREATE TRIGGER cooldown_ready AFTER UPDATE ON bifrost_server.workflow_run
                FOR EACH ROW WHEN (NEW.current_node = 'cooldown-sleep' AND NEW.status = 'Waiting')
                EXECUTE FUNCTION notify_cooldown();
            LISTEN cooldown_ready;
            """,
            connection);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
