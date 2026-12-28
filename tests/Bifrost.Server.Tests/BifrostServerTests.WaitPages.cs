// =============================================================================
// <copyright file="BifrostServerTests.WaitPages.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Tests.Shared;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The due waits of the server host as a page: the workers evaluate the timers of one claim at the same time, one call
/// applies them, and a fault of one run or of the call does not keep the other runs.
/// </summary>
public sealed partial class BifrostServerTests
{
    /// <summary>
    /// A page of due sleeps has more successors than the pool has places. The workers evaluate it with a bound, one call
    /// applies it, each step runs one time, and each place comes back.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ServerAppliesADuePageAsOneSetWithMoreStepsThanPlaces()
    {
        await using var page = await ServerWaitPage.StartAsync(places: 4);
        int running = 0;
        int most = 0;
        var together = new DeterministicLatch();
        page.Runtime.BeforeWaitEvaluationProbe = async (_, token) =>
        {
            int now = Interlocked.Increment(ref running);
            InterlockedMax(ref most, now);
            if (now >= 2)
            {
                together.Release();
            }

            await together.WaitAsync(TimeSpan.FromSeconds(30), token);
            Interlocked.Decrement(ref running);
        };
        await page.ParkAsync(Enumerable.Range(0, 24).Select(static index => $"run-{index}"));
        await Assert.That(await page.MakeDueAsync()).IsEqualTo(24);

        await page.Runtime.DrainDueTimedWaitsAsync(page.Limit);
        await ServerSweepLoop.RunWhileAsync(page.Runtime, () => page.WaitForSuccessAsync(), page.Limit);

        await Assert.That(await page.CountAsync(
            "SELECT count(DISTINCT resolved_at) FROM bifrost_server.workflow_timer WHERE tenant = $1 AND status = 'Fired'")).IsEqualTo(1L)
            .Because("one call applies the 24 timers of the page");
        await Assert.That(most).IsBetween(2, 16);
        await page.AssertEachStepRanOnceAsync();
    }

    /// <summary>
    /// The call of a page fails with a deadlock, which is no fault of an item. The sweep applies the timers one at a time,
    /// so no run waits for the end of its claim, and the sweep reports no failure.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ServerAppliesEachTimerOfAPageWhoseCallHadADeadlock()
    {
        await using var page = await ServerWaitPage.StartAsync(places: 32);
        await page.ParkAsync(Enumerable.Range(0, 8).Select(static index => $"run-{index}"));
        await ExecuteSqlAsync(page.ConnectionString, """
            CREATE FUNCTION public.second_timer_fails() RETURNS trigger LANGUAGE plpgsql AS $fault$
            DECLARE fired integer := COALESCE(NULLIF(current_setting('bifrost_test.fired', true), ''), '0')::integer + 1;
            BEGIN
                PERFORM set_config('bifrost_test.fired', fired::text, true);
                IF fired = 2 THEN RAISE SQLSTATE '40P01'; END IF;
                RETURN NEW;
            END $fault$;
            CREATE TRIGGER second_timer_fails BEFORE UPDATE ON bifrost_server.workflow_timer FOR EACH ROW
                WHEN (NEW.status = 'Fired' AND OLD.status = 'Pending') EXECUTE FUNCTION public.second_timer_fails();
            """);
        await Assert.That(await page.MakeDueAsync()).IsEqualTo(8);

        await page.Runtime.DrainDueTimedWaitsAsync(page.Limit);

        await Assert.That(await page.CountAsync("SELECT count(*) FROM bifrost_server.workflow_timer WHERE tenant = $1 AND status = 'Fired'")).IsEqualTo(8L);
        await page.WaitForSuccessAsync();
        await page.AssertEachStepRanOnceAsync();
    }

    /// <summary>
    /// One page has a run that another session holds and a run whose evaluation fails the whole request of the worker. The
    /// other runs of that request are evaluated again alone and advance. The sweep then reports the run that it did not
    /// serve, and a later claim serves both.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ServerServesTheOtherRunsOfAPageWithAHeldRunAndAFailedEvaluation()
    {
        await using var page = await ServerWaitPage.StartAsync(places: 32);
        await page.ParkAsync(["held", "poison", "run-1", "run-2", "run-3", "run-4"]);
        page.PoisonScope = "poison";
        await Assert.That(await page.MakeDueAsync()).IsEqualTo(6);

        await using (var holderScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(page.ConnectionString, page.Limit))
        {
            var holder = holderScope.Connection;
            await using var hold = await holder.BeginTransactionAsync(page.Limit);
            await using (var lockRun = new NpgsqlCommand(
                "SELECT 1 FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = 'held' FOR UPDATE", holder, hold))
            {
                PgParamBuilder.For(lockRun.Parameters).Text(ServerWaitPage.Tenant);
                await Assert.That(await lockRun.ExecuteScalarAsync(page.Limit)).IsEqualTo(1);
            }

            var reported = await Assert.ThrowsAsync<ServerWorkflowRuntime.DueWaitNotServedException>(() => page.Runtime.DrainDueTimedWaitsAsync(page.Limit));
            await Assert.That(reported!.InnerException).IsNotNull();
            await page.WaitForSuccessAsync("run-1", "run-2", "run-3", "run-4");
            await hold.RollbackAsync(page.Limit);
        }

        foreach (string scope in new[] { "held", "poison" })
        {
            var waiting = await page.ReadAsync(scope);
            await Assert.That(waiting.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
            await Assert.That(waiting.CurrentNode).IsEqualTo("nap");
        }

        page.PoisonScope = null;
        await Assert.That(await page.MakeDueAsync()).IsEqualTo(2);
        await page.Runtime.DrainDueTimedWaitsAsync(page.Limit);
        await page.WaitForSuccessAsync();
        await page.AssertEachStepRanOnceAsync();
    }

    /// <summary>
    /// A sweep stops while the call of its page runs. The call is one transaction, so no run moves, and each reserved place
    /// comes back: the next claim starts the steps in the same places.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ServerSweepThatStopsDuringACallAppliesNothingAndGivesBackItsPlaces()
    {
        await using var page = await ServerWaitPage.StartAsync(places: 4);
        await page.ParkAsync(["run-1", "run-2", "run-3", "run-4"]);
        await Assert.That(await page.MakeDueAsync()).IsEqualTo(4);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(page.Limit);

        await using (var holderScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(page.ConnectionString, page.Limit))
        {
            var holder = holderScope.Connection;
            await using var hold = await holder.BeginTransactionAsync(page.Limit);
            await using var lockTimer = new NpgsqlCommand(
                "SELECT pg_backend_pid() FROM bifrost_server.workflow_timer WHERE tenant = $1 AND scope = 'run-4' FOR UPDATE", holder, hold);
            PgParamBuilder.For(lockTimer.Parameters).Text(ServerWaitPage.Tenant);
            int pid = (int)(await lockTimer.ExecuteScalarAsync(page.Limit))!;
            var sweep = page.Runtime.DrainDueTimedWaitsAsync(stop.Token);
            await DeterministicLatch.PollUntilAsync(
                async _ => await page.CountAsync($"SELECT count(*) FROM pg_stat_activity WHERE {pid} = ANY (pg_blocking_pids(pid)) AND $1 <> ''") > 0,
                TimeSpan.FromSeconds(30),
                page.Limit);

            await stop.CancelAsync();
            await sweep;
            await hold.RollbackAsync(page.Limit);
        }

        await Assert.That(await page.CountAsync("SELECT count(*) FROM bifrost_server.workflow_timer WHERE tenant = $1 AND status = 'Pending'")).IsEqualTo(4L);
        await Assert.That(await page.MakeDueAsync()).IsEqualTo(4);
        long queuedClaims = page.Log.Count("claim_queued_leases");
        await page.Runtime.DrainDueTimedWaitsAsync(page.Limit);
        await page.WaitForSuccessAsync();
        await Assert.That(page.Log.Count("claim_queued_leases") - queuedClaims).IsEqualTo(0L).Because("each step takes a place in the call of the page");
        await page.AssertEachStepRanOnceAsync();
    }

    /// <summary>
    /// One due wait fails each evaluation. The recovery sweep still ends its pass, so a run whose process died is recovered
    /// in the same pass, and the sweep then reports the wait that it did not serve.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ServerRecoversAnExpiredLeaseInASweepWithAPoisonWait()
    {
        await using var page = await ServerWaitPage.StartAsync(places: 4);
        await page.ParkAsync(["lost", "poison"]);
        page.PoisonScope = "poison";
        var lost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        page.HoldNextStep = lost.Task;
        await Assert.That(await page.MakeDueAsync()).IsEqualTo(2);
        await Assert.ThrowsAsync<ServerWorkflowRuntime.DueWaitNotServedException>(() => page.Runtime.DrainDueTimedWaitsAsync(page.Limit));
        await page.StepEntered.WaitAsync(page.Limit);

        await ExecuteSqlAsync(page.ConnectionString, $"""
            UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = '{ServerWaitPage.Tenant}' AND outcome_kind IS NULL;
            UPDATE bifrost_server.workflow_run SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = '{ServerWaitPage.Tenant}' AND lease_id IS NOT NULL;
            """);
        await Assert.That(await page.MakeDueAsync()).IsEqualTo(1);
        await Assert.ThrowsAsync<ServerWorkflowRuntime.DueWaitNotServedException>(() => page.Runtime.RecoverInFlightWorkflowsAsync(CancellationToken.None));

        await page.WaitForSuccessAsync("lost");
        await Assert.That((await page.ReadAsync("poison")).Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        lost.SetResult();
    }

    /// <summary>The stop waits for the detached work of the kernels and the wake timer, and a stopped host starts no more of it.</summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ServerStopWaitsForTheDetachedWorkOfItsKernels()
    {
        await using var page = await ServerWaitPage.StartAsync(places: 4);
        await page.ParkAsync(["run-1"]);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await Assert.That(page.Runtime.Detached.Run(() =>
        {
            entered.SetResult();
            return release.Task.WaitAsync(page.Limit);
        })).IsTrue();
        await entered.Task.WaitAsync(page.Limit);

        page.Runtime.MarkLifecycleStopped();
        var stopped = page.Runtime.WaitForDetachedTasksAsync(page.Limit);
        await Assert.That(stopped.IsCompleted).IsFalse();
        release.SetResult();
        await stopped;
        await Assert.That(page.Runtime.Detached.Run(static () => Task.CompletedTask)).IsFalse()
            .Because("a stopped host starts no new detached work");
    }

    private static void InterlockedMax(ref int target, int value)
    {
        int seen = Volatile.Read(ref target);
        while (seen < value)
        {
            int prior = Interlocked.CompareExchange(ref target, value, seen);
            if (prior == seen)
            {
                return;
            }

            seen = prior;
        }
    }

    /// <summary>
    /// A server with no background sweep, so only the test claims a page. Each run sleeps for one hour, runs one step and
    /// ends. The state of a run holds its scope.
    /// </summary>
    private sealed class ServerWaitPage : IAsyncDisposable
    {
        public const string Tenant = "tenant-wait-page";
        private const string Workflow = "wait-page-wf";
        private readonly CancellationTokenSource limit = new(TimeSpan.FromSeconds(25)); // Below the 30 seconds of a claim.
        private readonly ConcurrentQueue<string> steps = new();
        private readonly List<string> scopes = [];
        private readonly TaskCompletionSource stepEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private PrivateDatabase database = null!;
        private RunningApp worker = null!;
        private LoggedHost server = null!;
        private long places;

        private ServerWaitPage()
        {
        }

        public CommandLog Log { get; } = new();

        public ServerWorkflowRuntime Runtime { get; private set; } = null!;

        public string ConnectionString => this.database.ConnectionString;

        public CancellationToken Limit => this.limit.Token;

        /// <summary>Gets or sets the scope whose sleep fails each request of the worker that carries it.</summary>
        public string? PoisonScope { get; set; }

        /// <summary>Gets or sets a task that the next step waits for. The steps after it do not wait.</summary>
        public Task? HoldNextStep { get; set; }

        /// <summary>Gets a task that ends when the held step has started.</summary>
        public Task StepEntered => this.stepEntered.Task;

        public static async Task<ServerWaitPage> StartAsync(int places)
        {
            var page = new ServerWaitPage { database = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase()) };
            page.worker = await StartLoopbackHttp2AppAsync(page.MapWorker);
            page.server = await StartLoggedServerHostAsync(page.ConnectionString, page.worker.BaseUri, page.Log, places, backgroundRecovery: false);
            page.Runtime = page.server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            await page.Runtime.InitializeAsync();
            page.Runtime.RegisterWorkflowRoute("default", new string('7', 64), Workflow, 1);
            await WaitVisitGuard.InstallAsync(page.ConnectionString);
            return page;
        }

        public async Task ParkAsync(IEnumerable<string> runs)
        {
            foreach (string scope in runs)
            {
                var start = StartOf(Workflow, scope) with { InitialState = StateOf(scope) };
                var started = await this.Runtime.StartWorkflowAsync(Tenant, start, this.Limit);
                await Assert.That(started.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
                this.scopes.Add(scope);
            }

            this.places = await this.CountPlacesAsync();
        }

        /// <summary>Makes each open sleep due with its queue row, in one statement.</summary>
        public async Task<int> MakeDueAsync()
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.ConnectionString, this.Limit);
            var connection = connectionScope.Connection;
            await using var command = new NpgsqlCommand(
                """
                WITH due AS (
                    UPDATE bifrost_server.workflow_timer SET due_at = clock_timestamp() - interval '1 second'
                    WHERE tenant = $1 AND status = 'Pending'
                    RETURNING timer_id
                )
                UPDATE bifrost_server.workflow_queue AS q SET not_before = clock_timestamp() - interval '1 second'
                FROM due
                WHERE q.invocation_id = due.timer_id AND q.queue_kind = 2
                """,
                connection);
            PgParamBuilder.For(command.Parameters).Text(Tenant);
            return await command.ExecuteNonQueryAsync(this.Limit);
        }

        public Task<long> CountAsync(string sql) => CountRowsAsync(this.ConnectionString, sql, Tenant);

        public async Task<ServerWorkflowSnapshot> ReadAsync(string scope) =>
            (await this.Runtime.QueryWorkflowStateAsync(Tenant, Workflow, 1, scope, this.Limit))!;

        public async Task WaitForSuccessAsync(params string[] runs)
        {
            foreach (string scope in runs.Length == 0 ? this.scopes.ToArray() : runs)
            {
                var settled = await this.Runtime.AttachWorkflowAsync(Tenant, Workflow, 1, scope, this.Limit);
                await Assert.That(settled?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(scope);
            }
        }

        public async Task AssertEachStepRanOnceAsync()
        {
            await Assert.That(this.steps.Order(StringComparer.Ordinal).SequenceEqual(this.scopes.Order(StringComparer.Ordinal))).IsTrue()
                .Because(string.Join(',', this.steps));
            await Assert.That(await this.CountAsync("SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1")).IsEqualTo(0L);
            await Assert.That(await this.CountPlacesAsync()).IsEqualTo(this.places);
        }

        public async ValueTask DisposeAsync()
        {
            await this.server.DisposeAsync();
            await this.worker.DisposeAsync();
            await this.database.DisposeAsync();
            this.limit.Dispose();
        }

        private static StateEnvelopeV1 StateOf(string scope) => MakeStateEnvelope(JsonSerializer.SerializeToElement(new { scope }, WireOptions));

        private static string ScopeOf(BindingEvaluateItemV1 item) =>
            JsonSerializer.SerializeToElement(item.CurrentState!.Payload, WireOptions).GetProperty("scope").GetString()!;

        private Task<long> CountPlacesAsync() => this.CountAsync(
            """
            SELECT (SELECT count(*) FROM bifrost_server.workflow_slot WHERE tenant = $1)
                 + (SELECT COALESCE(sum(active_count), 0) FROM bifrost_allocation.pool)
            """);

        private void MapWorker(WebApplication endpoints)
        {
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                if (batch.Items.Any(item => item.EvaluateKind == BindingEvaluateKindV1.SleepWake && ScopeOf(item) == this.PoisonScope))
                {
                    return Results.StatusCode(StatusCodes.Status500InternalServerError);
                }

                return Results.Json(
                    new BindingEvaluateBatchResponseV1
                    {
                        ProtocolVersion = "1.0",
                        Results = [.. batch.Items.Select(static item => item.EvaluateKind switch
                        {
                            BindingEvaluateKindV1.WorkflowStart => WaitStep(item, "nap", new { scope = ScopeOf(item) }, sleepMs: 3_600_000),
                            BindingEvaluateKindV1.SleepWake => DispatchScope(item),
                            _ => WaitRefusal(item),
                        })],
                    },
                    WireOptions);
            });
            endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                var request = (await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                this.steps.Enqueue(JsonSerializer.SerializeToElement(request.Input, WireOptions).GetProperty("scope").GetString()!);
                if (this.HoldNextStep is { } held)
                {
                    this.HoldNextStep = null;
                    this.stepEntered.TrySetResult();
                    await held;
                }

                http.Response.StatusCode = StatusCodes.Status200OK;
                http.Response.ContentType = "application/x-ndjson";
                JsonElement result = JsonSerializer.SerializeToElement(new { worked = true });
                await WriteNdjsonFrameAsync(http.Response, new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = result,
                    ResultSchemaId = "orders.work-result",
                    ResultDigest = ServerStepStore.ComputePrefixedSha256(result),
                    SpeculativeContinuation = new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = request.ContinuationContext!.ExpectedRunRevision,
                        NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "worked" }, WireOptions)),
                        NextNode = null,
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                    },
                }, http.RequestAborted);
            });
        }

        private static BindingEvaluateResultV1 DispatchScope(BindingEvaluateItemV1 item)
        {
            var step = DispatchStep(item, "do-work");
            return step with
            {
                Continuation = step.Continuation! with
                {
                    NextState = StateOf(ScopeOf(item)),
                    NextDispatch = step.Continuation.NextDispatch! with { Request = new { scope = ScopeOf(item) } },
                },
            };
        }
    }
}

/// <summary>
/// The background sweep of a server whose test turned it off, for the part of the test where steps wait for a place. A
/// queued step has no other guarantee that a host claims it.
/// </summary>
internal static class ServerSweepLoop
{
    /// <summary>Sweeps again and again until the work ends.</summary>
    /// <param name="runtime">The runtime of the server.</param>
    /// <param name="work">The work that needs the sweeps.</param>
    /// <param name="cancellationToken">A token that stops the sweeps.</param>
    /// <returns>A task that completes with the work, after the last sweep.</returns>
    public static async Task RunWhileAsync(ServerWorkflowRuntime runtime, Func<Task> work, CancellationToken cancellationToken)
    {
        using var done = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var sweeps = SweepAsync(runtime, done.Token);
        try
        {
            await work();
        }
        finally
        {
            await done.CancelAsync();
            await sweeps;
        }
    }

    private static async Task SweepAsync(ServerWorkflowRuntime runtime, CancellationToken stop)
    {
        try
        {
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async token =>
                {
                    await runtime.RecoverInFlightWorkflowsAsync(token);
                    return false;
                },
                TimeSpan.FromHours(1),
                stop);
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
        }
    }
}
