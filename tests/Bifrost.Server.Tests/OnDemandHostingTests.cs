// =============================================================================
// <copyright file="OnDemandHostingTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Hosting;
using Bifrost.Postgres;
using Bifrost.Schema;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

public sealed partial class BifrostServerTests
{
    private const string SuspensionChild = "BIFROST_TEST_SUSPENSION_CHILD";
    private const string SuspensionRecovery = "BIFROST_TEST_SUSPENSION_RECOVERY";

    // Move the database row across the grace boundary without relying on wall-clock sleeps.
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ACommittedDispatchWakesWhenTheRecoverySweepCanAdmitIt(bool stagedOnRun)
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var token = timeout.Token;
        var bootstrap = GetBaseConnectionString() ?? throw new InvalidOperationException("Missing test database.");
        await using var db = await PrivateDatabase.CreateAsync(bootstrap);
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Services.AddBifrostServer(db.ConnectionString, options =>
        {
            options.UseInsecureDevelopmentDefaults();
            options.StepLeaseDuration = TimeSpan.FromMilliseconds(375);
        });
        await using var app = builder.Build();
        var scope = app.Services.GetRequiredService<WorkflowWakeScope>();
        var grace = scope.CheckpointGrace ?? throw new InvalidOperationException("Expected the server recovery grace.");
        await Assert.That(grace).IsEqualTo(TimeSpan.FromMilliseconds(375));
        var source = scope.Source;
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, token);
        var connection = connectionScope.Connection;
        await using (var tx = await connection.BeginTransactionAsync(token))
        {
            foreach (var store in new[] { "allocator", "effects", "workflow" })
                await SchemaMigrator.ApplyAsync(store, SchemaMigrator.CurrentTarget(store), tx, token);
            await FencedCommit.CommitOnceAsync(tx, token);
        }

        await using var seed = source.CreateCommand("""
            WITH run AS (
                INSERT INTO bifrost_server.workflow_run
                    (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest,
                     generation, revision, status, service_schema, updated_at, staged_dispatch)
                VALUES ('a','job',1,'unadmitted',gen_random_uuid(),'deployment','graph',1,1,'Running','',
                        clock_timestamp() + interval '1 minute', CASE WHEN $1 THEN '{}'::jsonb END)
                RETURNING run_id, updated_at
            ), checkpoint AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (revision, run_id, loop_iterations, state_envelope, generation, staged_dispatch)
                SELECT 1, run_id, '{}', '{}', 1, CASE WHEN NOT $1 THEN '{}'::jsonb END FROM run
            )
            SELECT updated_at FROM run
            """);
        PgParamBuilder.For(seed.Parameters).Bool(stagedOnRun);
        var updated = (DateTime)(await seed.ExecuteScalarAsync(token) ?? throw new InvalidOperationException("Missing checkpoint."));
        var scheduled = await WorkflowWakePlan.ReadAsync(scope, null, token) as WorkflowWakePlan.Scheduled
            ?? throw new InvalidOperationException("Missing checkpoint wake.");
        await Assert.That(scheduled.ObservedAt + scheduled.Delay).IsEqualTo(updated + grace);
        var fresh = await ScanAsync();
        await Assert.That(fresh.SawFreshUnadmitted).IsTrue();
        await Assert.That(fresh.Candidates.Count).IsZero();
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope with { ServiceSchema = "embedded" }, null, token))
            .IsTypeOf<WorkflowWakePlan.Idle>();

        await using var expire = source.CreateCommand("""
            UPDATE bifrost_server.workflow_run SET updated_at = clock_timestamp() - interval '1 second'
            """);
        await expire.ExecuteNonQueryAsync(token);
        var due = await WorkflowWakePlan.ReadAsync(scope, null, token);
        await Assert.That(due).IsTypeOf<WorkflowWakePlan.Ready>();
        var stale = await ScanAsync();
        await Assert.That(stale.Candidates.Single().Scope).IsEqualTo("unadmitted");

        await using var advance = source.CreateCommand("""
            WITH run AS (
                UPDATE bifrost_server.workflow_run SET revision = 2, staged_dispatch = NULL RETURNING run_id
            )
            INSERT INTO bifrost_server.workflow_checkpoint(revision, run_id, loop_iterations, state_envelope, generation)
            SELECT 2, run_id, '{}', '{}', 1 FROM run
            """);
        await advance.ExecuteNonQueryAsync(token);
        var after = await WorkflowWakePlan.ReadAsync(scope, null, token);
        await Assert.That(after).IsTypeOf<WorkflowWakePlan.Idle>();
        var settled = await ScanAsync();
        await Assert.That(settled.Candidates.Count).IsZero();
        if (Environment.GetEnvironmentVariable("BIFROST_MODEL_CAPTURE") is { } folder)
        {
            int[][] frames = [[stagedOnRun ? 1 : 0, (int)grace.TotalMilliseconds,
                (int)(scheduled.ObservedAt + scheduled.Delay - updated).TotalMilliseconds,
                fresh.SawFreshUnadmitted ? 1 : 0, fresh.Candidates.Count, due is WorkflowWakePlan.Ready ? 1 : 0,
                stale.Candidates.Count, after is WorkflowWakePlan.Idle ? 1 : 0, settled.Candidates.Count]];
            await File.WriteAllTextAsync(Path.Combine(folder, stagedOnRun ? "staged_run.json" : "staged_latest.json"),
                JsonSerializer.Serialize(frames), token);
        }

        Task<(List<ServerWorkflowRuntime.RecoverableWorkflowCandidate> Candidates, bool SawFreshUnadmitted)> ScanAsync() =>
            ServerWorkflowStore.ScanRecoverableWorkflowCandidatesAsync(source, ["default"], 64, true, grace, null, token);
    }

    // Kill the child between commit and acknowledgement. Advance both deadlines in PostgreSQL
    // and start a second process with no notifications, alarm, cached state or connection pool.
    [Test]
    public async Task IndependentProbeRecoversCommittedTimerAfterProcessLoss()
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var token = timeout.Token;
        var bootstrap = GetBaseConnectionString()!;
        if (Environment.GetEnvironmentVariable(SuspensionChild) is { } address)
        {
            await RunChildHostAsync(bootstrap, new Uri(address), Environment.GetEnvironmentVariable(SuspensionRecovery) == "1", token);
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(bootstrap);
        int resumes = 0;
        long firstWake = 0;
        await using var worker = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var request = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(
                    http.Request.Body, WireOptions, http.RequestAborted))!;
                var results = new List<BindingEvaluateResultV1>();
                foreach (var item in request.Items)
                {
                    bool starting = item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart;
                    if (item.EvaluateKind == BindingEvaluateKindV1.SleepWake)
                    {
                        Interlocked.CompareExchange(ref firstWake, Stopwatch.GetTimestamp(), 0);
                        Interlocked.Increment(ref resumes);
                    }

                    results.Add(new BindingEvaluateResultV1
                    {
                        ItemId = item.ItemId,
                        Succeeded = true,
                        Continuation = new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = item.ExpectedRunRevision ?? 0,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { waiting = starting }, WireOptions)),
                            NextNode = starting ? "pause" : null,
                            SleepDurationMs = starting ? 600_000 : null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        },
                    });
                }

                return Results.Json(new BindingEvaluateBatchResponseV1 { ProtocolVersion = "1.0", Results = results }, WireOptions);
            });
        });

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(source, token))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync(token))
        {
            foreach (var store in new[] { "allocator", "effects", "workflow" })
                await SchemaMigrator.ApplyAsync(store, SchemaMigrator.CurrentTarget(store), tx, token);
            await FencedCommit.CommitOnceAsync(tx, token);
        }

        var frames = new List<int[]>();
        await using var listener = await PostgresNotificationSession.ConnectAsync(
            db.ConnectionString,
            ListenForTimerCommitAsync,
            static _ => { },
            cancellationToken: token);

        var start = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            ArgumentList =
            {
                typeof(BifrostServerTests).Assembly.Location,
                "--treenode-filter",
                "/*/*/BifrostServerTests/IndependentProbeRecoversCommittedTimerAfterProcessLoss",
            },
        };
        start.Environment["BIFROST_ALLOCATION_TEST_CONN"] = db.ConnectionString;
        start.Environment[SuspensionChild] = worker.BaseUri.AbsoluteUri;
        start.Environment.Remove("BIFROST_MODEL_CAPTURE");
        start.Environment.Remove(SuspensionRecovery);
        var initial = Stopwatch.GetTimestamp();
        TimeSpan park;
        using (var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("The recovery process did not start."))
        {
            var stdout = process.StandardOutput.ReadToEndAsync(token);
            var stderr = process.StandardError.ReadToEndAsync(token);
            try
            {
                var ready = listener.WaitNextAsync(token);
                var exited = process.WaitForExitAsync(token);
                if (await Task.WhenAny(ready, exited) == exited)
                    throw new InvalidOperationException($"The child exited before committing the timer ({process.ExitCode}).");
                await ready;
                park = Stopwatch.GetElapsedTime(initial);
                await SampleAsync(3);
            }
            finally
            {
                ReleaseResources(process);
                await process.WaitForExitAsync(CancellationToken.None);
                await Task.WhenAll(stdout, stderr);
            }
        }

        await SampleAsync(3);
        await using (var advance = source.CreateCommand("""
            WITH moved AS (
                UPDATE bifrost_server.workflow_timer SET due_at=statement_timestamp()
                WHERE status='Pending' AND scope='cold' RETURNING timer_id
            )
            UPDATE bifrost_server.workflow_queue q SET not_before=statement_timestamp()
            FROM moved WHERE q.invocation_id=moved.timer_id AND q.queue_kind=2
            """))
        {
            await Assert.That(await advance.ExecuteNonQueryAsync(token)).IsEqualTo(1);
        }

        await SampleAsync(1);
        start.Environment[SuspensionRecovery] = "1";
        var launch = Stopwatch.GetTimestamp();
        using (var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("The recovery process did not start."))
        {
            var stdout = process.StandardOutput.ReadToEndAsync(token);
            var stderr = process.StandardError.ReadToEndAsync(token);
            try
            {
                await process.WaitForExitAsync(token);
                await Assert.That(process.ExitCode).IsEqualTo(0);
            }
            finally
            {
                HandleReleaseResources(process);
                await process.WaitForExitAsync(CancellationToken.None);
                await Task.WhenAll(stdout, stderr);
            }
        }

        var exit = Stopwatch.GetElapsedTime(launch);
        await SampleAsync(0);
        await SampleAsync(0);
        await Assert.That(Volatile.Read(ref resumes)).IsEqualTo(1);
        var wake = Stopwatch.GetElapsedTime(launch, Volatile.Read(ref firstWake));
        await Assert.That(wake).IsGreaterThan(TimeSpan.Zero);
        Console.WriteLine(FormattableString.Invariant($"Cold processes park={park.TotalMilliseconds:F3} continuation={wake.TotalMilliseconds:F3} exit={exit.TotalMilliseconds:F3} ms"));
        if (Environment.GetEnvironmentVariable("BIFROST_MODEL_CAPTURE") is { } folder)
            await File.WriteAllTextAsync(Path.Combine(folder, "cold_process.json"), JsonSerializer.Serialize(frames), token);

        async Task SampleAsync(int expected)
        {
            await using var probe = source.CreateCommand("""
                SELECT (SELECT count(*)::int FROM bifrost_server.workflow_timer WHERE status='Pending'),
                       (SELECT count(*)::int FROM bifrost_server.workflow_queue),
                       CASE WHEN wake_at IS NULL THEN 0 WHEN wake_at<=observed_at THEN 1 ELSE 3 END,
                       (SELECT revision FROM bifrost_server.workflow_run WHERE scope='cold')
                FROM bifrost_server.read_wake_plan_v1('',ARRAY['default'], ARRAY[1], ARRAY[1], ARRAY[]::text[])
                """);
            await using var sample = await probe.ExecuteReaderAsync(token);
            await Assert.That(await sample.ReadAsync(token)).IsTrue();
            frames.Add([sample.GetInt32(0), sample.GetInt32(1), sample.GetInt32(2), sample.GetInt32(3), Volatile.Read(ref resumes)]);
            await Assert.That(frames[^1][2]).IsEqualTo(expected);
        }

        static void ReleaseResources(Process process)
        {
            if (!process.HasExited) process.Kill();
        }

        static void HandleReleaseResources(Process process)
        {
            if (!process.HasExited) process.Kill();
        }
    }

    private static async Task RunChildHostAsync(string database, Uri address, bool recover, CancellationToken token)
    {
        if (!address.IsLoopback || new NpgsqlConnectionStringBuilder(database).Database?.StartsWith("bifrost_srv_", StringComparison.Ordinal) != true)
            throw new InvalidOperationException("Cold-process tests require a local worker and a private database.");
        await using var server = await StartServerHostAsync(database, address,
            services => services.AddBifrostOnDemandHosting<ProbeController>(options =>
            {
                if (recover) options.IdleTimeout = TimeSpan.FromMilliseconds(250);
            }), poolCapacity: 1);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.RegisterWorkflowRoute("default", new string('a', 64), "cold-job", 1);
        if (recover)
        {
            var controller = (ProbeController)server.App.Services.GetRequiredService<IWorkflowHostController>();
            var settled = await runtime.AttachWorkflowAsync("test", "cold-job", 1, "cold", token)
                ?? throw new InvalidOperationException("The replacement host lost the committed run.");
            await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            controller.AllowStop = true;
            await controller.Stopped.Task.WaitAsync(token);
            await Assert.That(controller.Alarm).IsNull();
            await Assert.That(server.App.Lifetime.ApplicationStopping.IsCancellationRequested).IsTrue();
            return;
        }

        var run = await runtime.StartWorkflowAsync("test", new ServerWorkflowStartRequest
        {
            WorkflowName = "cold-job",
            WorkflowVersion = 1,
            Scope = "cold",
            OperationKey = "start-once",
            InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { waiting = true }, WireOptions)),
        }, token);
        await Assert.That(run.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database);
        await using var notify = source.CreateCommand("NOTIFY timer_committed");
        await notify.ExecuteNonQueryAsync(token);
        await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
    }

    private sealed class ProbeController : IWorkflowHostController
    {
        internal volatile bool AllowStop;
        internal TimeSpan? Alarm { get; private set; }
        internal TaskCompletionSource Stopped { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ProbeController(Microsoft.Extensions.Hosting.IHostApplicationLifetime lifetime)
        {
            lifetime.ApplicationStopping.Register(() => this.Stopped.TrySetResult());
        }

        public ValueTask<string?> GetSuspensionTicketAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<string?>(this.AllowStop ? "second" : null);

        public ValueTask<bool> TryCommitSuspensionAsync(string ticket, TimeSpan? wakeAfter, CancellationToken cancellationToken = default)
        {
            this.Alarm = wakeAfter;
            return ValueTask.FromResult(this.AllowStop && ticket == "second");
        }
    }

    private static async ValueTask ListenForTimerCommitAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var listen = new NpgsqlCommand("LISTEN timer_committed", connection);
        await listen.ExecuteNonQueryAsync(cancellationToken);
    }
}
