// =============================================================================
// <copyright file="BifrostServerTests.CoordinatorCrash.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Text.Json;
using Bifrost.Postgres;
using Bifrost.Schema;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

public sealed partial class BifrostServerTests
{
    private const string CoordinatorProcess = "BIFROST_TEST_COORDINATOR_PROCESS";

    /// <summary>Only the coordinator dies. The worker, its journal, two pending waits and the protected result survive.</summary>
    /// <remarks>A fused completion can retain the work ID. Check the slot, lease, deadline and pending carrier on both stores.</remarks>
    [Test]
    public async Task KilledCoordinatorRecoversPendingWorkAndAFiredTimerOnce()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(4));
        var token = deadline.Token;
        if (Environment.GetEnvironmentVariable(CoordinatorProcess) is { } options)
        {
            var child = JsonSerializer.Deserialize<CoordinatorProcessOptions>(options)
                ?? throw new InvalidOperationException("Missing coordinator launch options.");
            await RunUntilKilledAsync(child, token);
            return;
        }

        string admin = RequireWaitProtocolDatabase();
        await using var database = await PrivateDatabase.CreateEmptyAsync(admin);
        await using var journal = await PrivateDatabase.CreateEmptyAsync(ReceiverDatabase(admin));
        string direct = Unpooled(database.ConnectionString);
        await PrepareCoordinatorCrashAsync(direct, journal.ConnectionString, token);
        var attempts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var effects = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var replays = new ConcurrentBag<string>();
        await using var worker = await StartReleasedWorkerWithLedgerAsync(attempts, effects, replays, journal.ConnectionString);
        await KillAtWaitingBarrierAsync(direct, worker.BaseUri, token);
        await Assert.That(await ScalarOfAsync<long>(journal.ConnectionString, "SELECT count(*) FROM accepted")).IsEqualTo(1L);
        await Assert.That(await ScalarOfAsync<long>(direct,
            "SELECT count(*) FROM bifrost_server.workflow_run WHERE status='Waiting'")).IsEqualTo(2L);
        var due = await ReadVisitDeadlineAsync(direct, "workflow_timer", "due_at", "resume-timer");
        await Assert.That(due).IsNotNull();
        await Assert.That(await ScalarOfAsync<long>(
            direct,
            """
            SELECT count(*) FROM bifrost_server.workflow_timer t
            JOIN bifrost_server.workflow_queue q ON q.invocation_id = t.timer_id
            WHERE t.scope = 'resume-timer' AND t.status = 'Pending' AND t.due_at = q.not_before
            """)).IsEqualTo(1L);
        Console.WriteLine($"{DateTimeOffset.UtcNow:O} coordinator stopped, pending timer due={due:O}");

        await using (var replacement = await StartReleasedHostAsync(direct, worker.BaseUri))
        {
            var runtime = replacement.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            var paid = await runtime.SignalWorkflowAsync(ReleasedTenant, ReleasedTableFlow, 1, "pending-signal", SignalOf(PaymentSignal, "s1"), token);
            await Assert.That(paid.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            var timer = await runtime.AttachWorkflowAsync(ReleasedTenant, ReleasedTableFlow, 1, "resume-timer", token);
            await Assert.That(timer?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await WaitForStageAsync(runtime, ReleasedTableFlow, "resume-timer", "awake", token);
            await WaitForStageAsync(runtime, ReleasedGraphFlow, "paid-before-stop", "charged", token);
        }

        await Assert.That(await ScalarOfAsync<long>(direct,
            """
            SELECT count(*) FROM bifrost_server.workflow_timer t
            JOIN bifrost_server.workflow_run r ON r.scope = t.scope
            WHERE t.scope = 'resume-timer' AND t.status = 'Fired' AND t.resolved_at >= t.due_at
              AND r.status = 'Succeeded' AND r.revision = t.revision + 1
            """)).IsEqualTo(1L);
        var firedDue = await ScalarOfAsync<DateTime>(direct,
            "SELECT due_at FROM bifrost_server.workflow_timer WHERE scope='resume-timer'");
        await Assert.That(new DateTimeOffset(firedDue)).IsEqualTo(due.GetValueOrDefault());
        await Assert.That(await ScalarOfAsync<long>(direct,
            """
            SELECT count(*) FROM bifrost_server.workflow_run
            WHERE status='Succeeded' AND lease_id IS NULL AND lease_expires_at IS NULL
              AND current_node IS NULL AND staged_dispatch IS NULL
            """)).IsEqualTo(3L);
        await Assert.That(await ScalarOfAsync<long>(direct,
            """
            SELECT count(*) FROM bifrost_allocation.intent
            WHERE outcome_kind IS NULL OR lease_id IS NOT NULL OR fast_lease_id IS NOT NULL
            """)).IsEqualTo(0L);
        await Assert.That(await ScalarOfAsync<long>(direct, "SELECT count(*) FROM bifrost_server.workflow_run")).IsEqualTo(3L);
        await Assert.That(await ScalarOfAsync<long>(direct, "SELECT count(*) FROM bifrost_server.workflow_slot")).IsEqualTo(0L);
        await Assert.That(await ScalarOfAsync<long>(direct, "SELECT count(*) FROM bifrost_server.workflow_queue")).IsEqualTo(0L);
        await Assert.That(await ScalarOfAsync<long>(journal.ConnectionString, "SELECT count(*) FROM accepted")).IsEqualTo(1L);
        await Assert.That(attempts.Single().Value).IsEqualTo(1);
        await Assert.That(replays).IsEmpty();
        Console.WriteLine($"{DateTimeOffset.UtcNow:O} replacement={Environment.ProcessId} succeeded=3 timer=1 leases=0 queue=0 receiver=1");
    }

    /// <summary>Start the one-hour sleep 59 minutes before boot. Adoption sets the timer and queue deadline together.
    /// The replacement must service the original deadline with no fixture writes to either table.</summary>
    private static async Task PrepareCoordinatorCrashAsync(string direct, string journal, CancellationToken token)
    {
        await CreateReceiverAsync(journal, token);
        await BuildReleasedStoreAsync(direct);
        await using (var source = await WorkflowConnectionScope.OpenFromConnectionStringAsync(direct, token))
        {
            await ReleasedStartAsync(source.Connection, ReleasedGraphFlow, "paid-before-stop", "default", ReleasedGraphDigest,
                "Running", "charge", ReleasedStaged(), canDirect: true);
            var digest = CompileReleasedTableCatalog().Digest;
            await ReleasedStartAsync(source.Connection, ReleasedTableFlow, "pending-signal", ReleasedTableDeployment, digest, "Waiting", "await-payment");
            await ReleasedStartAsync(source.Connection, ReleasedTableFlow, "resume-timer", ReleasedTableDeployment, digest, "Waiting", "nap");
        }

        foreach (string store in (string[])["allocator", "effects", "workflow"])
        {
            var (code, output) = await RunSchemaToolAsync(direct, "apply", store, SchemaMigrator.CurrentTarget(store));
            await Assert.That(code).IsEqualTo(0).Because(output);
        }

        await ExecuteSqlAsync(
            direct,
            """
            UPDATE bifrost_server.workflow_run
            SET started_at = now() - interval '59 minutes', updated_at = now() - interval '59 minutes'
            WHERE scope = 'resume-timer' AND status = 'Waiting'
            """);
    }

    private static async Task KillAtWaitingBarrierAsync(string direct, Uri worker, CancellationToken token)
    {
        var ready = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var barrier = await StartLoopbackHttp2AppAsync(app =>
            app.MapPost("/ready/{identity:int}", (int identity) => Results.Ok(ready.TrySetResult(identity))));
        var options = new CoordinatorProcessOptions(direct, worker, barrier.BaseUri);
        var start = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            ArgumentList =
            {
                typeof(BifrostServerTests).Assembly.Location, "--treenode-filter",
                "/*/*/BifrostServerTests/" + nameof(KilledCoordinatorRecoversPendingWorkAndAFiredTimerOnce),
            },
            Environment = { [CoordinatorProcess] = JsonSerializer.Serialize(options) },
        };
        using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start)
            ?? throw new InvalidOperationException("Could not start the child coordinator.");
        try
        {
            var ended = process.WaitForExitAsync(token);
            var notified = await Task.WhenAny(ready.Task, ended).WaitAsync(token);
            if (notified == ended)
            {
                throw new InvalidOperationException("Coordinator exited before its waiting barrier.");
            }

            await Assert.That(await ready.Task).IsEqualTo(process.Id);
            Console.WriteLine($"{DateTimeOffset.UtcNow:O} killing pid={process.Id} protected=1 pending=2");
        }
        finally
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
            await process.WaitForExitAsync(token);
        }

        await Assert.That(process.ExitCode).IsNotEqualTo(0);
    }

    private static async Task RunUntilKilledAsync(CoordinatorProcessOptions child, CancellationToken token)
    {
        await using var host = await StartReleasedHostAsync(child.Connection, child.Worker);
        var runtime = host.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await WaitForStageAsync(runtime, ReleasedGraphFlow, "paid-before-stop", "charged", token);
        await Assert.That(await ScalarOfAsync<long>(child.Connection,
            "SELECT count(*) FROM bifrost_server.workflow_timer WHERE status='Pending'")).IsEqualTo(1L);
        await Assert.That(await ScalarOfAsync<long>(child.Connection,
            "SELECT count(*) FROM bifrost_server.workflow_signal_cursor WHERE status='Pending'")).IsEqualTo(1L);
        using var client = new HttpClient { DefaultRequestVersion = HttpVersion.Version20, DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact };
        using var result = await client.PostAsync(new Uri(child.Barrier, $"/ready/{Environment.ProcessId}"), null, token);
        result.EnsureSuccessStatusCode();
        await new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task.WaitAsync(token);
    }

    private static string ReceiverDatabase(string fallback) =>
        Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? fallback;

    private static async Task CreateReceiverAsync(string connection, CancellationToken token)
    {
        await using var receiver = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connection, token);
        await using var create = new NpgsqlCommand(
            """
            CREATE TABLE accepted(id text PRIMARY KEY, received timestamptz NOT NULL DEFAULT clock_timestamp());
            CREATE TABLE deliveries(id text NOT NULL, observed timestamptz NOT NULL DEFAULT clock_timestamp());
            """, receiver.Connection);
        await create.ExecuteNonQueryAsync(token);
    }

    private static async Task<bool> RecordIndependentEffectAsync(string connection, string key, CancellationToken token)
    {
        await using var source = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connection, token);
        await using var insert = new NpgsqlCommand(
            """
            WITH observed AS (INSERT INTO deliveries(id) VALUES ($1) RETURNING id)
            INSERT INTO accepted(id) SELECT id FROM observed ON CONFLICT DO NOTHING
            """, source.Connection);
        PgParamBuilder.For(insert.Parameters).Text(key);
        return await insert.ExecuteNonQueryAsync(token) == 1;
    }

    private sealed record CoordinatorProcessOptions(string Connection, Uri Worker, Uri Barrier);
}
