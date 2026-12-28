// =============================================================================
// <copyright file="BifrostServerTests.Streams.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Text.Json;

using Bifrost.Contracts.Generated;

using Bifrost.Postgres;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.DependencyInjection;

using Npgsql;

namespace Bifrost.Server.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class BifrostServerTests
{
    /// <summary>
    /// Keeps the healthy request in flight until its peer has failed, and for connection loss
    /// first proves the healthy result is durable before cutting both other streams.
    /// </summary>
    [Test]
    [Arguments("reset")]
    [Arguments("malformed")]
    [Arguments("throw")]
    [Arguments("connection")]
    public async Task WorkflowStreamFaultRecoversOnlyUnresolvedAttempts(string fault)
    {
        await using var db = await PrivateDatabase.CreateAsync(ConnectionOrSkip());
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        var connections = new ConcurrentDictionary<string, ConnectionContext>();
        var entries = new ConcurrentQueue<(string Scope, string Connection, StepExecuteRequestV1 Request)>();
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var retry = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bool disconnect = fault == "connection";
        string[] scopes = disconnect ? ["slow", "other", "healthy"] : ["slow", "healthy"];
        int waiting = 0;
        async Task<bool> InterceptAsync(HttpContext http, StepExecuteRequestV1 step)
        {
            string scope = step.ContinuationContext!.Scope;
            entries.Enqueue((scope, http.Connection.Id, step));
            if (step.JobName != "hot-step-1")
            {
                return false;
            }

            if (step.Attempt > 1)
            {
                retry.TrySetResult();
                await release.Task.WaitAsync(token);
                return false;
            }

            if (Interlocked.Increment(ref waiting) == scopes.Length)
            {
                ready.TrySetResult();
            }

            await ready.Task.WaitAsync(token);
            if (scope == "healthy")
            {
                if (!disconnect)
                {
                    await retry.Task.WaitAsync(token);
                }

                return false;
            }

            await WriteNdjsonFrameAsync(http.Response, new StepHeartbeatFrameV1
            {
                ObservedAtUtc = "2026-12-12T00:00:00Z",
            }, token);
            switch (fault)
            {
                case "reset":
                    http.Features.Get<IHttpResetFeature>()!.Reset(8);
                    break;
                case "malformed":
                    await http.Response.WriteAsync("{broken}\n", token);
                    break;
                case "throw":
                    throw new InvalidOperationException("Injected handler failure after a heartbeat.");
                default:
                    await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(http.RequestAborted);
                    break;
            }

            return true;
        }

        await using var worker = await StartLoopbackHttp2AppAsync(
            app => MapHotThreeStepWorker(app, TimeSpan.Zero, InterceptAsync),
            connection => connections[connection.ConnectionId] = connection);
        await using var server = await StartServerHostAsync(db.ConnectionString, worker.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.RegisterWorkflowRoute("dep-hot-wf", ServerWorkflowRuntime.EmptyGraphDigest, "hot-three-step", 1);
        try
        {
            await Task.WhenAll(scopes.Select(async scope => await runtime.StartWorkflowAsync("tenant-hot", new ServerWorkflowStartRequest
            {
                WorkflowName = "hot-three-step",
                WorkflowVersion = 1,
                Scope = scope,
                DeploymentId = "dep-hot-wf",
                InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { step = 0 }, WireOptions)),
            }, token)));
            await ready.Task.WaitAsync(token);
            var healthy = await runtime.AttachWorkflowAsync("tenant-hot", "hot-three-step", 1, "healthy", token);
            await Assert.That(healthy?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(healthy?.Revision).IsEqualTo(4);
            var originalConnections = entries.Where(e => e.Request.JobName == "hot-step-1" && e.Request.Attempt == 1)
                .Select(e => e.Connection).Distinct().ToArray();
            await Assert.That(originalConnections.Length).IsEqualTo(1);
            if (disconnect)
            {
                connections[originalConnections.Single()].Abort();
                await retry.Task.WaitAsync(token);
            }
        }
        finally
        {
            release.TrySetResult();
        }

        var codec = server.App.Services.GetRequiredService<ServerLeaseTokenCodec>();
        foreach (var scope in scopes)
        {
            var result = await runtime.AttachWorkflowAsync("tenant-hot", "hot-three-step", 1, scope, token);
            await Assert.That(result?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(result?.Revision).IsEqualTo(4);
            var calls = entries.Where(e => e.Scope == scope).ToArray();
            await Assert.That(calls.Length).IsEqualTo(scope == "healthy" ? 3 : 4);
            var starts = calls.Where(e => e.Request.JobName == "hot-step-1").ToArray();
            if (scope == "healthy")
            {
                continue;
            }

            await Assert.That(starts.Length).IsEqualTo(2);
            await Assert.That(starts[1].Request.Attempt).IsEqualTo(2);
            await Assert.That(starts[1].Request.EffectScope).IsEqualTo(starts[0].Request.EffectScope);
            await Assert.That(starts[1].Request.WorkId).IsEqualTo(starts[0].Request.WorkId);
            await Assert.That(codec.TryValidate(starts[0].Request.LeaseToken, DateTimeOffset.UtcNow, out var first, out _)).IsTrue();
            await Assert.That(codec.TryValidate(starts[1].Request.LeaseToken, DateTimeOffset.UtcNow, out var second, out _)).IsTrue();
            await Assert.That(first!.LeaseId).IsNotEqualTo(second!.LeaseId);
            await Assert.That(first.Generation).IsEqualTo(second.Generation);
            await Assert.That(first.InvocationId).IsEqualTo(second.InvocationId);
            await Assert.That(starts[1].Connection != starts[0].Connection).IsEqualTo(disconnect);
        }

        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, token);
        var conn = connScope.Connection;
        await using var verify = new NpgsqlCommand(
            """
            SELECT (SELECT count(*) FROM bifrost_server.workflow_checkpoint WHERE node_key IS NOT NULL),
                   (SELECT count(*) FROM bifrost_server.workflow_checkpoint WHERE node_key IS NULL),
                   (SELECT count(*) FROM bifrost_server.workflow_slot),
                   (SELECT count(*) FROM bifrost_server.workflow_run WHERE lease_id IS NOT NULL OR lease_expires_at IS NOT NULL),
                   (SELECT count(*) FROM bifrost_allocation.pool WHERE active_count <> 0),
                   (SELECT count(*) FROM bifrost_allocation.pool_tenant_active WHERE active_count <> 0),
                   (SELECT count(*) FROM bifrost_allocation.intent WHERE outcome_kind IS NULL)
            """, conn);
        await using var reader = await verify.ExecuteReaderAsync(token);
        await Assert.That(await reader.ReadAsync(token)).IsTrue();
        await Assert.That(reader.GetInt64(0)).IsEqualTo(3L * scopes.Length);
        await Assert.That(reader.GetInt64(1)).IsEqualTo(scopes.Length);
        for (int index = 2; index < reader.FieldCount; index++)
        {
            await Assert.That(reader.GetInt64(index)).IsEqualTo(0L);
        }
    }

    [Test]
    [Arguments("single-line-span")]
    [Arguments("bom-crlf-multiframe")]
    [Arguments("fragmented-multisegment")]
    public async Task UnaryStepExecutorDecodesSingleLineSpanAndStreamReaderFallbackFrames(string mode)
    {
        await using var db = await PrivateDatabase.CreateAsync(ConnectionOrSkip());
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var token = timeout.Token;

        string largePadding = new('z', 9000);
        DateTimeOffset initialHeartbeat = new(2026, 12, 13, 4, 59, 0, TimeSpan.Zero);
        DateTimeOffset expectedHeartbeat = new(2026, 12, 13, 5, 0, 0, TimeSpan.Zero);
        var releaseCompletion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var worker = await StartLoopbackHttp2AppAsync(app =>
        {
            app.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                var req = await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted);
                http.Response.StatusCode = StatusCodes.Status200OK;
                http.Response.ContentType = "application/x-ndjson";

                var hb1 = new StepHeartbeatFrameV1
                {
                    ObservedAtUtc = initialHeartbeat.ToString("O"),
                    ProgressDetail = "tick-1",
                };
                var hb2 = new StepHeartbeatFrameV1
                {
                    ObservedAtUtc = expectedHeartbeat.ToString("O"),
                    ProgressDetail = "tick-2",
                };
                var completed = new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = JsonSerializer.SerializeToElement(new { echo = (req ?? throw new InvalidOperationException("Expected non-null value.")).OperationKey, pad = mode == "fragmented-multisegment" ? largePadding : "ok" }, WireOptions),
                    ResultSchemaId = "bifrost.json",
                };

                if (mode == "single-line-span")
                {
                    string single = JsonSerializer.Serialize<StepStreamFrameV1>(completed, WireOptions) + "\n";
                    await http.Response.Body.WriteAsync(System.Text.Encoding.UTF8.GetBytes(single), http.RequestAborted);
                    await http.Response.Body.FlushAsync(http.RequestAborted);
                }
                else if (mode == "bom-crlf-multiframe")
                {
                    string coalescedHeartbeats =
                        JsonSerializer.Serialize<StepStreamFrameV1>(hb1, WireOptions) + "\r\n\r\n" +
                        JsonSerializer.Serialize<StepStreamFrameV1>(hb2, WireOptions) + "\r\n";
                    byte[] hbBytes = System.Text.Encoding.UTF8.GetBytes(coalescedHeartbeats);
                    byte[] withBom = [0xEF, 0xBB, 0xBF, .. hbBytes];
                    await http.Response.Body.WriteAsync(withBom, http.RequestAborted);
                    await http.Response.Body.FlushAsync(http.RequestAborted);

                    await releaseCompletion.Task.WaitAsync(http.RequestAborted);

                    string completedLine = JsonSerializer.Serialize<StepStreamFrameV1>(completed, WireOptions) + "\r\n";
                    await http.Response.Body.WriteAsync(System.Text.Encoding.UTF8.GetBytes(completedLine), http.RequestAborted);
                    await http.Response.Body.FlushAsync(http.RequestAborted);
                }
                else
                {
                    byte[] lineBytes = System.Text.Encoding.UTF8.GetBytes(
                        JsonSerializer.Serialize<StepStreamFrameV1>(completed, WireOptions) + "\n");
                    for (int offset = 0; offset < lineBytes.Length; offset += 97)
                    {
                        int count = Math.Min(97, lineBytes.Length - offset);
                        await http.Response.Body.WriteAsync(lineBytes.AsMemory(offset, count), http.RequestAborted);
                        await http.Response.Body.FlushAsync(http.RequestAborted);
                        await Task.Yield();
                    }
                }
            });
        });

        await using var server = await StartServerHostAsync(db.ConnectionString, worker.BaseUri);
        var executor = server.App.Services.GetRequiredService<HttpStepExecutor>();
        Guid workId = Guid.CreateVersion7();
        var execReq = new Bifrost.Durable.Workflow.StepExecutionRequest
        {
            Address = new Bifrost.Execution.Continuation.DispatchAddress("tenant-ndjson", "scope-ndjson", 1, Guid.CreateVersion7()),
            WorkId = workId,
            LeaseId = Guid.CreateVersion7(),
            AttemptId = Guid.CreateVersion7(),
            EffectId = Guid.CreateVersion7(),
            ActivationId = "dep-ndjson",
            GraphDigest = ServerWorkflowRuntime.EmptyGraphDigest,
            Executable = new Bifrost.Services.Compilation.ActivatedJobExecutable(
                new Bifrost.Services.VersionedKey("ndjson-job", 1),
                "ndjson-job",
                ServerWorkflowRuntime.EmptyGraphDigest,
                ServerWorkflowRuntime.EmptyGraphDigest,
                ServerWorkflowRuntime.EmptyGraphDigest,
                ServerWorkflowRuntime.EmptyGraphDigest),
            OperationKey = "op-" + mode,
            InputSchema = "bifrost.json",
            InputUtf8 = "{}"u8.ToArray(),
            ResultSchema = "bifrost.json",
            ExecutionDeadline = DateTimeOffset.UtcNow.AddMinutes(5),
        };

        Bifrost.Durable.Workflow.StepExecutionOutcome outcome;
        var execTask = executor.ExecuteAsync(execReq, token).AsTask();
        try
        {
            if (mode == "bom-crlf-multiframe")
            {
                await TryGetLatestHeartbeatAsync(token, expectedHeartbeat, releaseCompletion, executor, workId);
            }

            outcome = await execTask;
        }
        finally
        {
            releaseCompletion.TrySetResult();
        }

        await Assert.That(executor.TryGetLatestHeartbeat(workId, out _)).IsFalse();
        await Assert.That(outcome.Outcome.Kind).IsEqualTo(Bifrost.Durable.Allocation.AllocationOutcomeKind.Succeeded);
        await Assert.That((outcome.Result ?? throw new InvalidOperationException("Expected non-null value.")).Value.GetProperty("echo").GetString()).IsEqualTo("op-" + mode);
        if (mode == "fragmented-multisegment")
        {
            await Assert.That(outcome.Result.Value.GetProperty("pad").GetString()).IsEqualTo(largePadding);
        }

        static async ValueTask TryGetLatestHeartbeatAsync(
            CancellationToken token,
            DateTimeOffset expectedHeartbeat,
            TaskCompletionSource releaseCompletion,
            HttpStepExecutor executor,
            Guid workId)
        {
            while (!executor.TryGetLatestHeartbeat(workId, out var observedHb) || observedHb != expectedHeartbeat)
            {
                await Task.Delay(5, token);
            }

            await Assert.That(executor.TryGetLatestHeartbeat(workId, out var verifiedHb)).IsTrue();
            await Assert.That(verifiedHb).IsEqualTo(expectedHeartbeat);
            releaseCompletion.TrySetResult();
        }
    }
}
