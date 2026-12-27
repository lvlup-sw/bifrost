// =============================================================================
// <copyright file="OnDemandHostingTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Hosting;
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

        await using var source = NpgsqlDataSource.Create(db.ConnectionString);
        await using var connection = await source.OpenConnectionAsync(token);
        await using (var tx = await connection.BeginTransactionAsync(token))
        {
            foreach (var store in new[] { "allocator", "effects", "workflow" })
                await SchemaMigrator.ApplyAsync(store, SchemaMigrator.CurrentTarget(store), tx, token);
            await tx.CommitAsync(token);
        }

        var frames = new List<int[]>();
        await using (var listen = new NpgsqlCommand("LISTEN timer_committed", connection))
            await listen.ExecuteNonQueryAsync(token);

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
                var ready = connection.WaitAsync(token);
                var exited = process.WaitForExitAsync(token);
                if (await Task.WhenAny(ready, exited) == exited)
                    throw new InvalidOperationException($"The child exited before committing the timer ({process.ExitCode}).");
                await ready;
                park = Stopwatch.GetElapsedTime(initial);
                await SampleAsync(3);
            }
            finally
            {
                if (!process.HasExited) process.Kill();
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
                if (!process.HasExited) process.Kill();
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
        await using var source = NpgsqlDataSource.Create(database);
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
}
