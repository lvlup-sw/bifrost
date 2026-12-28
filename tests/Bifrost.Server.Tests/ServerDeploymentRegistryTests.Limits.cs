// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.Limits.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Globalization;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Tests.Shared;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The two time limits that a published program states for a dispatch: its deadline, after which the step does not begin,
/// and its timeout, after which a running attempt stops. The server enforces both, as the embedded host does.
/// </summary>
public sealed partial class ServerDeploymentRegistryTests
{
    private const string FarDeadline = "9000-01-01T00:00:00.000Z";

    /// <summary>
    /// An attempt that runs longer than the timeout of its dispatch stops: its result does not count, and its handler gets
    /// the cancellation. The retry policy decides on a next attempt, which gets the whole timeout again. The program
    /// handles the last failure by the failure route. A handler that does not look at its token does not delay the run.
    /// </summary>
    [Test]
    [Arguments(1, false)]
    [Arguments(2, false)]
    [Arguments(1, true)]
    public async Task AnAttemptStopsAtTheTimeoutOfItsDispatch(int maxAttempts, bool ignoresItsToken)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var attempts = new ConcurrentQueue<int>();
        var cancelled = new DeterministicLatch();
        var release = new DeterministicLatch();
        await using var worker = await StartRetryWorkerAsync(async (context, ct) =>
        {
            attempts.Enqueue(context.Attempt);
            if (context.Attempt > 1)
            {
                return;
            }

            _ = ct.Register(cancelled.Release);
            await release.WaitAsync(TimeSpan.FromSeconds(60), ignoresItsToken ? CancellationToken.None : ct);
        });
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, Flow(
            "timed-flow",
            "charge",
            Dispatch(
                "charge",
                "finish",
                "finish",
                Result(),
                string.Create(CultureInfo.InvariantCulture, $"\"timeout\":\"PT1S\",\"retry\":{{\"maxAttempts\":{maxAttempts},\"delay\":\"PT0S\"}}"))));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        ServerWorkflowSnapshot finished;
        try
        {
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart("timed-flow", "late", count: 5));
            finished = await AttachAsync(runtime, "timed-flow", "late");
            await cancelled.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            release.Release();
        }

        await Assert.That(finished.Status).IsEqualTo(maxAttempts == 1 ? ServerWorkflowRunStatus.Failed : ServerWorkflowRunStatus.Succeeded)
            .Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(maxAttempts == 1 ? 0 : 6);
        await Assert.That(attempts.ToArray()).IsEquivalentTo(Enumerable.Range(1, maxAttempts));
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// An attempt that stops at its timeout inside an external effect leaves an effect that can have happened. The run
    /// goes to review, and no next attempt repeats the effect.
    /// </summary>
    [Test]
    public async Task ATimeoutInsideAnEffectMovesTheRunToReview()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        int effects = 0;
        await using var worker = await StartRetryWorkerAsync(async (context, ct) =>
            await context.ExecuteExternalEffectAsync(
                "charge",
                "account",
                null,
                async token =>
                {
                    int count = Interlocked.Increment(ref effects);
                    await Task.Delay(TimeSpan.FromSeconds(20), token);
                    return count;
                },
                ct));
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, Flow(
            "timed-flow",
            "charge",
            Dispatch("charge", "finish", "finish", Result(), "\"timeout\":\"PT2S\",\"retry\":{\"maxAttempts\":3,\"delay\":\"PT0S\"}")));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("timed-flow", "effect", count: 5));
        var finished = await AttachAsync(runtime, "timed-flow", "effect");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(Volatile.Read(ref effects)).IsEqualTo(1);
    }

    /// <summary>
    /// A handler that does not look at its token can ask for an effect permit after its attempt passed the timeout. When the
    /// permit opens before the server ends the attempt, the run goes to review, also when the program would try again, begin
    /// a rollback or enter a wait. The effect runs one time.
    /// </summary>
    [Test]
    [Arguments("finish", 1, false)]
    [Arguments("finish", 3, false)]
    [Arguments("finish", 1, true)]
    [Arguments("nap", 1, false)]
    public async Task AnEffectThatOpensAtTheTimeoutMovesTheRunToReview(string failureRoute, int maxAttempts, bool undo)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var timedOut = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var opened = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int effects = 0;
        await using var worker = await StartRetryWorkerAsync(async (context, _) =>
        {
            await timedOut.Task.WaitAsync(TimeSpan.FromSeconds(30));
            await context.ExecuteExternalEffectAsync(
                "charge",
                "account",
                null,
                async _ =>
                {
                    int count = Interlocked.Increment(ref effects);
                    opened.TrySetResult();
                    await release.Task.WaitAsync(TimeSpan.FromSeconds(30));
                    return count;
                },
                CancellationToken.None);
        });
        const string nap = """{"kind":"Sleep","key":"nap","routes":[{"kind":"Next","label":"next","target":"finish"}],"duration":{"kind":"literal","value":{"type":"duration","value":"PT0.05S"}}}""";
        string charge = Dispatch(
            "charge",
            "finish",
            failureRoute,
            Result(),
            string.Create(CultureInfo.InvariantCulture, $"\"timeout\":\"PT1S\",\"retry\":{{\"maxAttempts\":{maxAttempts},\"delay\":\"PT0S\"}}"));
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, Flow(
            "timed-flow", "before", Dispatch("before", "charge", "finish", Result(), undo ? Undo("before") : null), failureRoute == "nap" ? charge + "," + nap : charge));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.AfterAttemptLostProbe = async ct =>
        {
            timedOut.TrySetResult();
            await opened.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);
        };

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("timed-flow", "opened", count: 5));
        var finished = await AttachAsync(runtime, "timed-flow", "opened", seconds: 20);

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(Volatile.Read(ref effects)).IsEqualTo(1);
        await Assert.That(await CountAsync(db.ConnectionString, Rollbacks, PortableTenant)).IsEqualTo(0L);
        release.TrySetResult();
    }

    /// <summary>
    /// A handler can leave work behind that asks for an effect permit after its result. The store then refuses the end of
    /// the run, and the run goes to review. It does not stay without an owner.
    /// </summary>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AnEffectThatOpensAfterTheResultMovesTheRunToReview(bool succeeds)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var committing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var opened = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task left = Task.CompletedTask;
        await using var worker = await StartRetryWorkerAsync((context, _) =>
        {
            left = Task.Run(async () =>
            {
                await committing.Task.WaitAsync(TimeSpan.FromSeconds(30));
                try
                {
                    await context.ExecuteExternalEffectAsync(
                        "charge",
                        "account",
                        null,
                        async _ =>
                        {
                            opened.TrySetResult();
                            await release.Task.WaitAsync(TimeSpan.FromSeconds(30));
                            return 1;
                        },
                        CancellationToken.None);
                }
                catch (Exception error)
                {
                    opened.TrySetException(error);
                }
            });
            return succeeds ? ValueTask.CompletedTask : throw new InvalidOperationException("The attempt fails.");
        });
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, RetryFlow("""{"maxAttempts":1,"delay":"PT0S"}"""));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.BeforeStepCommitProbe = async ct =>
        {
            committing.TrySetResult();
            await opened.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);
        };

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("retry-flow", "left", count: 5));
        var finished = await AttachAsync(runtime, "retry-flow", "left", seconds: 20);

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        release.TrySetResult();
        await left;
    }

    /// <summary>
    /// A step whose commit did not go through keeps its lease until the lease ends, and the recovery then runs the step
    /// again with the next attempt number. This applies when the lease ends just before the commit and when the commit
    /// throws, before and after an effect. The effect runs one time.
    /// </summary>
    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task AStepWhoseCommitIsLostRunsAgain(bool effect, bool throws)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var attempts = new ConcurrentQueue<int>();
        int effects = 0;
        await using var worker = await StartRetryWorkerAsync(async (context, _) =>
        {
            attempts.Enqueue(context.Attempt);
            if (effect)
            {
                await context.ExecuteExternalEffectAsync(
                    "charge", "account", null, _ => ValueTask.FromResult(Interlocked.Increment(ref effects)), CancellationToken.None);
            }
        });
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, RetryFlow("""{"maxAttempts":3,"delay":"PT0S"}"""), static options => options.StepLeaseDuration = TimeSpan.FromSeconds(2));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        int commits = 0;
        runtime.BeforeStepCommitProbe = async ct =>
        {
            if (Interlocked.Increment(ref commits) > 1)
            {
                return;
            }

            if (throws)
            {
                throw new NpgsqlException("The connection broke.");
            }

            await WaitForLeaseEndAsync(db.ConnectionString, ct);
        };

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("retry-flow", "lost", count: 5));
        var finished = await AttachAsync(runtime, "retry-flow", "lost", seconds: 20);

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(attempts.ToArray()).IsEquivalentTo([1, 2]);
        await Assert.That(Volatile.Read(ref effects)).IsEqualTo(effect ? 1 : 0);
        await Assert.That(await CountAsync(db.ConnectionString, HeldPlaces, PortableTenant)).IsEqualTo(0L);
    }

    /// <summary>
    /// The recovery runs a step again, and the lease of that attempt ends while an effect is open. The run goes to review.
    /// It does not stay without an owner.
    /// </summary>
    [Test]
    public async Task ARecoveredStepWhoseLeaseEndsWithAnOpenEffectMovesTheRunToReview()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var refund = new TaskCompletionSource<Task<int>>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var worker = await StartRetryWorkerAsync(async (context, stop) =>
        {
            if (context.Attempt == 1)
            {
                await context.ExecuteExternalEffectAsync("charge", "account", null, static _ => ValueTask.FromResult(1), CancellationToken.None);
                return;
            }

            var opened = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var observation = context.ExecuteExternalEffectAsync(
                "refund",
                "account",
                null,
                async _ =>
                {
                    opened.TrySetResult();
                    await release.Task.WaitAsync(TimeSpan.FromSeconds(30));
                    return 1;
                },
                CancellationToken.None).AsTask();
            refund.SetResult(observation);
            await opened.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await WaitForLeaseEndAsync(db.ConnectionString, stop);
        });
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, RetryFlow("""{"maxAttempts":3,"delay":"PT0S"}"""), static options => options.StepLeaseDuration = TimeSpan.FromSeconds(2));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        int commits = 0;
        runtime.BeforeStepCommitProbe = _ => Interlocked.Increment(ref commits) == 1
            ? throw new NpgsqlException("The connection broke.")
            : ValueTask.CompletedTask;

        try
        {
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart("retry-flow", "open", count: 5));
            var finished = await AttachAsync(runtime, "retry-flow", "open", seconds: 20);
            await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        }
        finally
        {
            release.TrySetResult();
        }

        var rejected = await Assert.ThrowsAsync<BifrostLeaseLostException>(
            () => refund.Task.Unwrap().WaitAsync(TimeSpan.FromSeconds(10)));
        await Assert.That(rejected!.StatusCode).IsEqualTo(System.Net.HttpStatusCode.Conflict);
    }

    /// <summary>
    /// An undo whose lease ends just before its commit runs again, and the run then ends. The rollback does not stay
    /// without an owner.
    /// </summary>
    [Test]
    public async Task AnUndoWhoseLeaseEndsBeforeItsCommitRunsAgain()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        int undos = 0;
        await using var worker = await StartUndoWorkerAsync(calls, hold: async (context, _) =>
        {
            if (context.OperationKey.StartsWith("undo-", StringComparison.Ordinal) && Interlocked.Increment(ref undos) == 1)
            {
                await WaitForLeaseEndAsync(db.ConnectionString, CancellationToken.None);
            }
        });
        await using var server = await StartRetryHostAsync(
            db.ConnectionString,
            worker,
            Flow("saga-flow", "s0", Dispatch("s0", "fail", "finish", Result(), Undo("s0")), Dispatch("fail", "finish", "finish", Result())),
            static options => options.StepLeaseDuration = TimeSpan.FromSeconds(2));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("saga-flow", "lost", count: 5));
        var finished = await AttachAsync(runtime, "saga-flow", "lost", seconds: 20);

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed);
        await Assert.That(calls.Where(static call => call.Operation.StartsWith("undo-", StringComparison.Ordinal)).Select(static call => call.Attempt).ToArray())
            .IsEquivalentTo([1, 2]);
    }

    private static async Task WaitForLeaseEndAsync(string connectionString, CancellationToken cancellationToken)
    {
        const string live = """
            SELECT (SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND lease_expires_at > clock_timestamp())
                 + (SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1 AND outcome_kind IS NULL AND lease_expires_at > clock_timestamp())
            """;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        await using var command = source.CreateCommand(live);
        PgParamBuilder.For(command.Parameters).Text(PortableTenant);
        while (Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture) > 0)
        {
            await Task.Delay(1, cancellationToken);
        }
    }

    /// <summary>
    /// After the server ended an attempt at its timeout, the lease of that attempt opens no effect permit. The run takes its
    /// failure route into a wait, and the effect that the old handler asks for does not run.
    /// </summary>
    [Test]
    public async Task AnEffectDoesNotOpenAfterItsAttemptEndedAtTheTimeout()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var refused = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        int effects = 0;
        await using var worker = await StartRetryWorkerAsync(async (context, _) =>
        {
            await ended.Task.WaitAsync(TimeSpan.FromSeconds(30));
            try
            {
                await context.ExecuteExternalEffectAsync(
                    "charge", "account", null, _ => ValueTask.FromResult(Interlocked.Increment(ref effects)), CancellationToken.None);
                refused.TrySetResult(null);
            }
            catch (Exception error)
            {
                refused.TrySetResult(error);
            }
        });
        const string nap = """{"kind":"Sleep","key":"nap","routes":[{"kind":"Next","label":"next","target":"finish"}],"duration":{"kind":"literal","value":{"type":"duration","value":"PT3600S"}}}""";
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, Flow(
            "timed-flow", "charge", Dispatch("charge", "finish", "nap", Result(), "\"timeout\":\"PT1S\",\"retry\":{\"maxAttempts\":1,\"delay\":\"PT0S\"}"), nap));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("timed-flow", "ended", count: 5));
        await WaitForRunAsync(runtime, "timed-flow", "ended", static run => run.CurrentNode == "nap" && run.Status == ServerWorkflowRunStatus.Waiting);
        ended.TrySetResult();

        await Assert.That(await refused.Task.WaitAsync(TimeSpan.FromSeconds(30))).IsNotNull();
        await Assert.That(Volatile.Read(ref effects)).IsEqualTo(0);
        await Assert.That(await CountAsync(db.ConnectionString, HeldPlaces, PortableTenant)).IsEqualTo(0L);
    }

    /// <summary>
    /// A step that waits for a place of its pool until its deadline does not begin: the worker gets no call, and the program
    /// takes the failure route. The step is an arm of a fork, or it is the first step of a run.
    /// </summary>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AStepThatWaitsForAPlacePastItsDeadlineDoesNotBegin(bool inAFork)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        DateTimeOffset deadline = default;
        var calls = new ConcurrentQueue<string>();
        await using var worker = await StartCompositionWorkerAsync(async (context, ct) =>
        {
            calls.Enqueue(context.OperationKey);
            var rest = deadline + TimeSpan.FromMilliseconds(500) - DateTimeOffset.UtcNow;
            await Task.Delay(rest > TimeSpan.Zero ? rest : TimeSpan.Zero, ct);
        });
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, workflows: null, configure: static opts => opts.DefaultPoolCapacity = 1);
        deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(8);
        string authored = deadline.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
        string workflows = ForkFlow(2, asEntry: true) + "," + Flow("one-flow", "one", Dispatch("one", "finish", "finish", Result()));
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(workflows.Replace(FarDeadline, authored, StringComparison.Ordinal)));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        if (inAFork)
        {
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart("fork-flow", "late", count: 5));
            var joined = await AttachAsync(runtime, "fork-flow", "late");
            await Assert.That(joined.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
            await Assert.That(StateCount(joined)).IsEqualTo(6).Because("One arm adds one to five, and the failure route of the other sets its count to zero.");
        }
        else
        {
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart("one-flow", "first", count: 5));
            await WaitForCountAsync(db.ConnectionString, HeldPlaces, 1);
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart("one-flow", "late", count: 7));
            var late = await AttachAsync(runtime, "one-flow", "late");
            await Assert.That(late.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
            await Assert.That(StateCount(late)).IsEqualTo(0);
        }

        await Assert.That(calls.Count).IsEqualTo(1);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A run that is paused until the deadline of its step passed does not begin that step when it resumes. The program takes
    /// the failure route.
    /// </summary>
    [Test]
    public async Task AStepThatIsPausedPastItsDeadlineDoesNotBeginAgain()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var attempts = new ConcurrentQueue<int>();
        await using var worker = await StartRetryWorkerAsync(async (context, ct) =>
        {
            attempts.Enqueue(context.Attempt);
            await Task.Delay(TimeSpan.FromSeconds(30), ct);
        });
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, workflows: null);
        DateTimeOffset deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(8);
        string authored = deadline.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(RetryFlow(null).Replace(FarDeadline, authored, StringComparison.Ordinal)));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("retry-flow", "paused", count: 5));
        await WaitForCountAsync(db.ConnectionString, HeldPlaces, 1);
        _ = await runtime.PauseWorkflowAsync(PortableTenant, "retry-flow", 1, "paused");
        var rest = deadline + TimeSpan.FromMilliseconds(500) - DateTimeOffset.UtcNow;
        await Task.Delay(rest > TimeSpan.Zero ? rest : TimeSpan.Zero);

        _ = await runtime.ResumeWorkflowAsync(PortableTenant, "retry-flow", 1, "paused");
        var finished = await AttachAsync(runtime, "retry-flow", "paused", seconds: 15);

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(0);
        await Assert.That(attempts.Count).IsLessThanOrEqualTo(1);
    }
}
