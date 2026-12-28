// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.Compensation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Tests.Shared;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The server runs the compensations of a published program: a run whose step fails with no handler undoes its applied
/// steps on the worker, newest first, and then ends with a failure, as on the embedded host.
/// </summary>
public sealed partial class ServerDeploymentRegistryTests
{
    private const string LedgerEntries =
        "SELECT count(*) FROM bifrost_server.workflow_compensation_ledger AS l JOIN bifrost_server.workflow_run AS r ON r.run_id = l.run_id WHERE r.tenant = $1";
    private const string UndoneEntries = LedgerEntries + " AND l.rolled_back";
    private const string PendingEntries = LedgerEntries + " AND NOT l.rolled_back";
    private const string Rollbacks = "SELECT count(*) FROM bifrost_server.workflow_rollback WHERE tenant = $1";
    private const string OpenRollbacks = Rollbacks + " AND NOT completed";
    private const string CompletedRollbacks =
        Rollbacks + " AND completed AND completed_at >= started_at AND active_step_ord IS NULL AND active_comp_invocation_id IS NULL";

    /// <summary>
    /// A terminal failure after one, two or three applied steps runs the undo of each step one time, newest first. The run
    /// ends <c>Failed</c>, and the store holds the evidence that the embedded host stores: each ledger entry is marked, one
    /// rollback is completed, and the checkpoints name the forward steps and then the undone steps in reverse. The steps
    /// share one lease when they stay in one pool, so each entry needs an invocation of its own.
    /// </summary>
    [Test]
    [Arguments(1, false)]
    [Arguments(2, false)]
    [Arguments(3, false)]
    [Arguments(3, true)]
    public async Task AFailedRunUndoesEachAppliedStepOneTimeInReverseOrder(int steps, bool ownPool)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls);
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, SagaFlow(steps), ownPool ? static opts => opts.AddPool("main", 2) : null);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("saga-flow", "failed", count: 5));
        var finished = await AttachAsync(runtime, "saga-flow", "failed");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(steps).Because("The failure route sets zero, and each undo adds one.");
        await Assert.That(UndoCalls(calls).SequenceEqual(Enumerable.Range(0, steps).Reverse().Select(static step => $"undo-s{step}"))).IsTrue()
            .Because(string.Join(' ', calls));
        string[] expected = [.. Enumerable.Range(0, steps).Select(static step => $"s{step}"), "fail", .. Enumerable.Range(0, steps).Reverse().Select(static step => $"s{step}"), "-"];
        await Assert.That(await CheckpointOrderAsync(db.ConnectionString, "failed")).IsEqualTo(string.Join(' ', expected));
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries, PortableTenant)).IsEqualTo((long)steps);
        await Assert.That(await CountAsync(db.ConnectionString, PendingEntries, PortableTenant)).IsEqualTo(0L);
        await Assert.That(await CountAsync(
            db.ConnectionString, LedgerEntries + " AND l.effect_id = replace(l.invocation_id::text, '-', '') AND l.fork_id IS NULL", PortableTenant)).IsEqualTo((long)steps);
        await Assert.That(await CountAsync(db.ConnectionString, Rollbacks, PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, CompletedRollbacks + " AND final_outcome = 'Failed' AND reason <> '' AND actor IS NULL", PortableTenant)).IsEqualTo(1L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
        await Assert.That(runtime.RemoteBindingBatchCount).IsEqualTo(0L);
    }

    /// <summary>
    /// The store holds the same evidence after the rollback of a run of the server as after the rollback of the same saga on
    /// the embedded host. A test of the embedded host compares its run with the same constant.
    /// </summary>
    [Test]
    public async Task ARollbackLeavesTheEvidenceThatTheEmbeddedHostLeaves()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartUndoWorkerAsync([]);
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, Flow(
            "mixed-flow",
            "step-1",
            Dispatch("step-1", "step-2", "finish", Result(), Undo("step-1")),
            Dispatch("step-2", "step-3", "finish", Result(), "\"compensation\":{\"key\":\"undo-step-2\",\"expression\":" + Field() + "}"),
            Dispatch("step-3", "fail", "finish", Result(), Undo("step-3")),
            Dispatch("fail", "finish", "finish", Result())));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("mixed-flow", "evidence", count: 5));
        _ = await AttachAsync(runtime, "mixed-flow", "evidence");

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await Assert.That(await RollbackEvidence.ReadAsync(source, PortableTenant, "evidence")).IsEqualTo(RollbackEvidence.OfThreeAppliedSteps);
    }

    /// <summary>
    /// A run that succeeds keeps its ledger entries and never runs an undo. A run that fails before a step applied has no
    /// entry, so it ends with the failure and no rollback.
    /// </summary>
    [Test]
    public async Task ARunWithNothingToUndoNeverCompensates()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls);
        await using var server = await StartRetryHostAsync(
            db.ConnectionString,
            worker,
            SagaFlow(2, fails: false) + "," + Flow("early-flow", "fail", Dispatch("fail", "s0", "finish", Result(), Undo("fail")), Dispatch("s0", "finish", "finish", Result(), Undo("s0"))));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("saga-flow", "healthy", count: 5));
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("early-flow", "early", count: 5));
        var healthy = await AttachAsync(runtime, "saga-flow", "healthy");
        var early = await AttachAsync(runtime, "early-flow", "early");

        await Assert.That(healthy.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(StateCount(healthy)).IsEqualTo(8);
        await Assert.That(early.Status).IsEqualTo(ServerWorkflowRunStatus.Failed);
        await Assert.That(UndoCalls(calls)).IsEmpty();
        await Assert.That(await CountAsync(db.ConnectionString, PendingEntries, PortableTenant)).IsEqualTo(2L);
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries, PortableTenant)).IsEqualTo(0L);
        await Assert.That(await CountAsync(db.ConnectionString, Rollbacks, PortableTenant)).IsEqualTo(0L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// An undo that fails runs again as its policy states: a new operation key for each attempt, the delay between them,
    /// and no more attempts than the policy allows. The store holds the attempt while the delay runs, and the run holds no
    /// place. With no policy the server gives an undo its own four attempts, as for each other step.
    /// </summary>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AnUndoThatFailsRunsAgain(bool authored)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls, static context => context.OperationKey.StartsWith("undo-s1", StringComparison.Ordinal) && context.Attempt < 3);
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, SagaFlow(2, authored ? """{"maxAttempts":3,"delay":"PT0.5S"}""" : null));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("saga-flow", "retried", count: 5));
        if (authored)
        {
            await WaitForCountAsync(db.ConnectionString, OpenRollbacks + " AND active_attempt = 2 AND active_step_ord IS NOT NULL", 1);
            await Assert.That(await CountAsync(db.ConnectionString, HeldPlaces, PortableTenant)).IsEqualTo(0L);
            await Assert.That(await CountAsync(db.ConnectionString, QueueRows + " AND not_before > clock_timestamp()", PortableTenant)).IsEqualTo(1L);
        }

        var finished = await AttachAsync(runtime, "saga-flow", "retried");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(2);
        (string, int)[] expected = authored
            ? [("undo-s1", 1), ("undo-s1:attempt-2", 2), ("undo-s1:attempt-3", 3), ("undo-s0", 1)]
            : [("undo-s1", 1), ("undo-s1", 2), ("undo-s1", 3), ("undo-s0", 1)];
        await Assert.That(calls.Where(static call => call.Operation.StartsWith("undo", StringComparison.Ordinal)).SequenceEqual(expected)).IsTrue()
            .Because(string.Join(' ', calls));
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries, PortableTenant)).IsEqualTo(2L);
        await Assert.That(await CountAsync(db.ConnectionString, CompletedRollbacks, PortableTenant)).IsEqualTo(1L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// An undo that fails each of its attempts, or whose result does not fit the schema of its job, stops the rollback: the
    /// run ends <c>Failed</c>, the older step is not undone, and the open rollback and the pending entries show it.
    /// </summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AnUndoThatFailsEachAttemptLeavesTheRollbackOpen(bool invalidResult)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(
            calls,
            context => !invalidResult && context.OperationKey.StartsWith("undo-s1", StringComparison.Ordinal),
            invalid: static context => context.OperationKey.StartsWith("undo-s1", StringComparison.Ordinal));
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, SagaFlow(2, """{"maxAttempts":2,"delay":"PT0.05S"}"""));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("saga-flow", "stopped", count: 5));
        var finished = await AttachAsync(runtime, "saga-flow", "stopped");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed);
        await Assert.That(StateCount(finished)).IsEqualTo(0);
        await Assert.That(UndoCalls(calls)).IsEquivalentTo(new[] { "undo-s1", "undo-s1:attempt-2" });
        await Assert.That(await CountAsync(db.ConnectionString, PendingEntries, PortableTenant)).IsEqualTo(2L);
        await Assert.That(await CountAsync(db.ConnectionString, OpenRollbacks, PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(
            db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_decision_failure WHERE tenant = $1 AND reason = 'InvalidStepResult'", PortableTenant))
            .IsEqualTo(invalidResult ? 2L : 0L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A server that stops while an undo runs, or while a delayed undo waits in the queue, loses nothing: the next server
    /// goes on with the same rollback at the same step. The undo that a worker already finished does not run again.
    /// </summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ARestartInTheMiddleOfARollbackGoesOnWithIt(bool delayed)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var worker = await StartUndoWorkerAsync(
            calls,
            context => delayed && context.OperationKey == "undo-s1",
            hold: (context, ct) => !delayed && context.OperationKey == "undo-s1" ? release.Task.WaitAsync(ct) : Task.CompletedTask);
        string workflows = SagaFlow(3, delayed ? """{"maxAttempts":2,"delay":"PT2S"}""" : null);
        string rollback;
        await using (var first = await StartRetryHostAsync(
            db.ConnectionString, worker, workflows, static opts => opts.StepLeaseDuration = TimeSpan.FromSeconds(2)))
        {
            await first.App.Services.GetRequiredService<ServerWorkflowRuntime>()
                .StartWorkflowAsync(PortableTenant, PortableStart("saga-flow", "restarted", count: 5));
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            while (!UndoCalls(calls).Contains("undo-s1"))
            {
                await Task.Delay(TimeSpan.FromMilliseconds(20), timeout.Token);
            }

            if (delayed)
            {
                await WaitForCountAsync(db.ConnectionString, OpenRollbacks + " AND active_attempt = 2", 1);
            }

            rollback = (await ReadTextAsync(db.ConnectionString, "SELECT rollback_id::text FROM bifrost_server.workflow_rollback WHERE tenant = $1", PortableTenant))!;
        }

        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries, PortableTenant)).IsEqualTo(1L);
        release.TrySetResult();
        await using var second = await StartPortableHostAsync(db.ConnectionString, counter: null);
        var finished = await AttachAsync(second.App.Services.GetRequiredService<ServerWorkflowRuntime>(), "saga-flow", "restarted");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(3);
        await Assert.That(UndoCalls(calls).Count(static call => call == "undo-s2")).IsEqualTo(1);
        await Assert.That(UndoCalls(calls).Count(static call => call == "undo-s0")).IsEqualTo(1);
        await Assert.That(UndoCalls(calls).Last()).IsEqualTo("undo-s0");
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries, PortableTenant)).IsEqualTo(3L);
        await Assert.That(await CountAsync(db.ConnectionString, Rollbacks, PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, CompletedRollbacks + $" AND rollback_id = '{rollback}'", PortableTenant)).IsEqualTo(1L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// An arm keeps its applied steps for the rollback of its parent. When an arm fails, or when a step after the join
    /// fails, the parent undoes the steps of all its arms and then its own older step, each one time. The arms themselves
    /// roll nothing back.
    /// </summary>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AFailureInAForkArmOrAfterTheJoinUndoesTheArmsAndTheParent(bool inTheArm)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls);
        string flow = Flow(
            "arms-flow",
            "before",
            Dispatch("before", "split", "finish", Result(), Undo("before")),
            """{"kind":"Fork","key":"split","routes":[{"kind":"Next","label":"left","target":"left"},{"kind":"Next","label":"right","target":"right"}]}""",
            Dispatch("left", "gather", "finish", Result(), Undo("left")),
            Dispatch("right", inTheArm ? "fail" : "gather", "finish", Result(), Undo("right")),
            inTheArm ? Dispatch("fail", "gather", "finish", Result()) : Dispatch("fail", "finish", "finish", Result()),
            Join(["left", inTheArm ? "fail" : "right"], inTheArm ? "finish" : "fail"));
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, flow);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("arms-flow", "forked", count: 5));
        var finished = await AttachAsync(runtime, "arms-flow", "forked");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        string[] undone = UndoCalls(calls);
        await Assert.That(undone).IsEquivalentTo(new[] { "undo-left", "undo-right", "undo-before" });
        await Assert.That(undone.Last()).IsEqualTo("undo-before");
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries + " AND l.fork_id IS NOT NULL AND r.scope <> 'forked'", PortableTenant)).IsEqualTo(2L);
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries + " AND l.fork_id IS NULL AND r.scope = 'forked'", PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, PendingEntries, PortableTenant)).IsEqualTo(0L);
        await Assert.That(await CountAsync(db.ConnectionString, Rollbacks, PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(
            db.ConnectionString, CompletedRollbacks + " AND scope = 'forked'" + (inTheArm ? " AND reason = 'unhandled-fork-arm-failure'" : string.Empty), PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, OpenBarriers, PortableTenant)).IsEqualTo(0L);
        await Assert.That(await CountAsync(db.ConnectionString, ArmOutcomes, PortableTenant)).IsEqualTo(2L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// The rollback of a parent undoes the steps of its arms. An operator cannot restart such an arm: its step would apply
    /// an effect whose ledger entry is already undone, and no rollback would take it.
    /// </summary>
    [Test]
    public async Task AnOperatorCannotRestartAnArmWhoseStepsItsParentUndid()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls);
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, Flow(
            "arms-flow",
            "split",
            """{"kind":"Fork","key":"split","routes":[{"kind":"Next","label":"left","target":"left"},{"kind":"Next","label":"right","target":"right"}]}""",
            Dispatch("left", "gather", "finish", Result(), Undo("left")),
            Dispatch("right", "gather", "finish", Result(), Undo("right")),
            Dispatch("fail", "finish", "finish", Result()),
            Join(["left", "right"], "fail")));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("arms-flow", "undone", count: 5));
        _ = await AttachAsync(runtime, "arms-flow", "undone");
        string arm = (await ReadTextAsync(
            db.ConnectionString,
            "SELECT r.scope FROM bifrost_server.workflow_compensation_ledger AS l JOIN bifrost_server.workflow_run AS r USING (run_id) WHERE r.tenant = $1 AND l.node_key = 'left' AND l.rolled_back",
            PortableTenant))!;
        int before = calls.Count;

        await Assert.That(async () => await runtime.RestartWorkflowAsync(PortableTenant, "arms-flow", 1, arm, new ServerWorkflowRestartRequest { FromNode = "left" }))
            .Throws<WorkflowOperatorConflictException>();

        await Assert.That(calls.Count).IsEqualTo(before);
    }

    /// <summary>
    /// A child that fails undoes its own steps first and then ends <c>Failed</c>. Its parent takes that end and undoes the
    /// steps that it applied before the call. Each run has one completed rollback.
    /// </summary>
    [Test]
    public async Task AFailureInAChildUndoesTheChildAndThenTheParent()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls);
        await using var server = await StartRetryHostAsync(
            db.ConnectionString,
            worker,
            SagaFlow(1) + "," + Flow("parent-flow", "before", Dispatch("before", "call", "finish", Result(), Undo("before")), Call("call", "saga-flow", "finish")));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("parent-flow", "with-child", count: 5));
        var finished = await AttachAsync(runtime, "parent-flow", "with-child");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(UndoCalls(calls).SequenceEqual(["undo-s0", "undo-before"])).IsTrue().Because(string.Join(' ', calls));
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries, PortableTenant)).IsEqualTo(2L);
        await Assert.That(await CountAsync(db.ConnectionString, CompletedRollbacks, PortableTenant)).IsEqualTo(2L);
        await Assert.That(await CountAsync(db.ConnectionString, CompletedRollbacks + " AND scope = 'with-child' AND reason = 'subworkflow-failed'", PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, ConsumedLinks + " AND terminal_outcome = 'Failed'", PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, RunsWith("Failed"), PortableTenant)).IsEqualTo(2L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// An operator who abandons a run in review ends it <c>Cancelled</c> and undoes nothing, as the review resolution of
    /// the embedded host does. The entry stays pending, so it shows that the step still applies.
    /// </summary>
    [Test]
    public async Task AnAbandonedRunIsCancelledAndUndoesNothing()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls);
        string missing = SetCount("{\"kind\":\"binary\",\"op\":\"index\",\"left\":" + Result("tags") + ",\"right\":" + Integer(3) + "}");
        await using var server = await StartRetryHostAsync(
            db.ConnectionString,
            worker,
            Flow("review-flow", "s0", Dispatch("s0", "s1", "finish", Result(), Undo("s0")), Dispatch("s1", "finish", "finish", missing, Undo("s1"))));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("review-flow", "abandoned", count: 5));
        var reviewed = await AttachAsync(runtime, "review-flow", "abandoned");
        await Assert.That(reviewed.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(await CountAsync(db.ConnectionString, PendingEntries, PortableTenant)).IsEqualTo(2L)
            .Because("The job of the step in review applied too, so its entry commits with the review.");

        _ = await runtime.AbandonWorkflowAsync(PortableTenant, "operator-1", new Bifrost.Contracts.Generated.RunAbandonRequestV1
        {
            WorkflowName = "review-flow",
            WorkflowVersion = 1,
            Scope = "abandoned",
            ExpectedGeneration = 1,
            Reason = "not needed",
        });

        var cancelled = await AttachAsync(runtime, "review-flow", "abandoned");
        await Assert.That(cancelled.Status).IsEqualTo(ServerWorkflowRunStatus.Cancelled);
        await Assert.That(UndoCalls(calls)).IsEmpty();
        await Assert.That(await CountAsync(db.ConnectionString, PendingEntries, PortableTenant)).IsEqualTo(2L);
        await Assert.That(await CountAsync(db.ConnectionString, Rollbacks, PortableTenant)).IsEqualTo(0L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A pause or a restart gives a run a new generation, and its forward steps would then start again over steps that a
    /// rollback undid. The server refuses both for a run that began a rollback, and the rollback goes on.
    /// </summary>
    [Test]
    public async Task AnOperatorCannotPauseOrRestartARunThatRollsBack()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var worker = await StartUndoWorkerAsync(
            calls, hold: (context, ct) => context.OperationKey == "undo-s0" ? release.Task.WaitAsync(ct) : Task.CompletedTask);
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, SagaFlow(1));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("saga-flow", "held", count: 5));
        await WaitForCountAsync(db.ConnectionString, OpenRollbacks, 1);

        await Assert.That(async () => await runtime.PauseWorkflowAsync(PortableTenant, "saga-flow", 1, "held")).Throws<WorkflowOperatorConflictException>();
        await Assert.That(RestartAsync).Throws<WorkflowOperatorConflictException>();
        release.TrySetResult();
        var finished = await AttachAsync(runtime, "saga-flow", "held");
        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed);
        await Assert.That(finished.Generation).IsEqualTo(1L);
        await Assert.That(RestartAsync).Throws<WorkflowOperatorConflictException>();
        await Assert.That(await CountAsync(db.ConnectionString, CompletedRollbacks, PortableTenant)).IsEqualTo(1L);

        async Task RestartAsync() =>
            await runtime.RestartWorkflowAsync(PortableTenant, "saga-flow", 1, "held", new ServerWorkflowRestartRequest { FromNode = "s0" });
    }

    /// <summary>
    /// A compensation can be a function of the program in place of a job. The server runs it in the commit that marks its
    /// entry, so no worker is asked, and a rollback can mix both kinds. Here the function adds ten.
    /// </summary>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ACompensationFunctionRunsOnTheServer(bool withAJob)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls);
        string ten = "\"compensation\":{\"key\":\"undo-f\",\"expression\":" + SetCount(Add(Field("count"), Integer(10))) + "}";
        await using var server = await StartRetryHostAsync(
            db.ConnectionString,
            worker,
            Flow(
                "function-flow",
                "f0",
                Dispatch("f0", "s1", "finish", Result(), ten),
                Dispatch("s1", "f2", "finish", Result(), withAJob ? Undo("s1") : ten),
                Dispatch("f2", "fail", "finish", Result(), ten),
                Dispatch("fail", "finish", "finish", Result())));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("function-flow", "functions", count: 5));
        var finished = await AttachAsync(runtime, "function-flow", "functions");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(withAJob ? 21 : 30);
        await Assert.That(UndoCalls(calls)).IsEquivalentTo(withAJob ? new[] { "undo-s1" } : []);
        await Assert.That(await CheckpointOrderAsync(db.ConnectionString, "functions")).IsEqualTo(withAJob ? "f0 s1 f2 fail s1 -" : "f0 s1 f2 fail -");
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries, PortableTenant)).IsEqualTo(3L);
        await Assert.That(await CountAsync(db.ConnectionString, CompletedRollbacks, PortableTenant)).IsEqualTo(1L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A compensation whose function fails cannot plan the rollback. The run goes to review with the evidence (DR-5), and
    /// its entries stay pending. The function is the one of the first undo, or it is the reducer of an undo that ran.
    /// </summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ACompensationWhoseFunctionFailsMovesTheRunToReview(bool afterTheJob)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls);
        string FourthTagOf(string list) => SetCount("{\"kind\":\"binary\",\"op\":\"index\",\"left\":" + list + ",\"right\":" + Integer(3) + "}");
        string broken = afterTheJob
            ? Undo("s0", onSuccess: FourthTagOf(Result("tags")))
            : "\"compensation\":{\"key\":\"undo-s0\",\"expression\":" + FourthTagOf(Field("tags")) + "}";
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, Flow("broken-flow", "s0", Dispatch("s0", "fail", "finish", Result(), broken), Dispatch("fail", "finish", "finish", Result())));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("broken-flow", "broken", count: 5));
        var reviewed = await AttachAsync(runtime, "broken-flow", "broken");

        await Assert.That(reviewed.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(await DecisionFailuresAsync(db.ConnectionString)).Contains(afterTheJob ? "s0" : "fail");
        await Assert.That(UndoCalls(calls)).IsEquivalentTo(afterTheJob ? new[] { "undo-s0" } : []);
        await Assert.That(await CountAsync(db.ConnectionString, PendingEntries, PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, CompletedRollbacks, PortableTenant)).IsEqualTo(0L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A step and an undo that take an effect permit hold a carrier lease, not a kernel lease. The ledger entry, the start
    /// of the rollback and its next step commit under that lease too, and the intent of the undo is completed.
    /// </summary>
    [Test]
    public async Task ARollbackWorksForStepsWithExternalEffects()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        int effects = 0;
        await using var worker = await StartUndoWorkerAsync(
            calls,
            hold: async (context, ct) => await context.ExecuteExternalEffectAsync("charge", "account", null, _ => ValueTask.FromResult(Interlocked.Increment(ref effects)), ct));
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, SagaFlow(2, """{"maxAttempts":2,"delay":"PT0.05S"}"""));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("saga-flow", "effects", count: 5));
        var finished = await AttachAsync(runtime, "saga-flow", "effects");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(2);
        await Assert.That(UndoCalls(calls).SequenceEqual(["undo-s1", "undo-s0"])).IsTrue().Because(string.Join(' ', calls));
        await Assert.That(Volatile.Read(ref effects)).IsEqualTo(5).Because("Two steps, the failing step one time for all its attempts, and two undos.");
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries, PortableTenant)).IsEqualTo(2L);
        await Assert.That(await CountAsync(db.ConnectionString, CompletedRollbacks, PortableTenant)).IsEqualTo(1L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
        await WaitForCountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1 AND outcome_kind IS NULL", 0);
    }

    /// <summary>
    /// A host whose pool admits work only through the allocator cannot dispatch an undo, because an undo starts from the
    /// queue. The run goes to review with the reason, and it never ends as a failure with steps that nobody undid.
    /// </summary>
    [Test]
    public async Task ARollbackIsReviewedWhenThePoolTakesNoWorkFromTheQueue()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls);
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, SagaFlow(1));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.AdmitThroughAllocatorOnly = true;

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("saga-flow", "allocated", count: 5));
        var reviewed = await AttachAsync(runtime, "saga-flow", "allocated");

        await Assert.That(reviewed.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(await DecisionFailuresAsync(db.ConnectionString)).Contains("fail");
        await Assert.That(UndoCalls(calls)).IsEmpty();
        await Assert.That(await CountAsync(db.ConnectionString, PendingEntries, PortableTenant)).IsEqualTo(1L);
    }

    /// <summary>
    /// The ledger entry of a compensable step goes in the one exchange that finishes the step. The run of two compensable
    /// steps takes the lane calls of the same run with no compensation.
    /// </summary>
    [Test]
    [CountGate("compensable-job", CountHost.Server)]
    public async Task ACompensableStepCommitsItsLedgerEntryInTheExchangeOfTheStep()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartUndoWorkerAsync([]);
        var counter = new ExchangeCounter();
        await using var server = await StartPortableHostAsync(
            db.ConnectionString, counter, configure: static opts => opts.EnableBackgroundRecovery = false);
        worker.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = server.BaseUri;
        await server.App.Services.GetRequiredService<ServerDeploymentRegistry>()
            .RegisterDeploymentAsync(PortableTenant, new ServerRegisterDeploymentRequest { DeploymentId = "dep-undo", BaseUri = worker.BaseUri });
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(
            SagaFlow(2, fails: false) + "," + Flow(
                "plain-flow", "s0", Dispatch("s0", "s1", "finish", Result()), Dispatch("s1", "last", "finish", Result()), Dispatch("last", "finish", "finish", Result()))));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await RunAsync("plain-flow", "warm");
        await RunAsync("saga-flow", "warm");

        long plain = await RunAsync("plain-flow", "measured");
        long mark = counter.Exchanges;
        long compensable = await RunAsync("saga-flow", "measured");

        await Assert.That(plain).IsEqualTo(4L);
        await Assert.That(compensable).IsEqualTo(plain).Because(string.Join('\n', counter.Log.Skip((int)mark).Select(static line => line.Length <= 110 ? line : line[..110])));
        await Assert.That(await CountAsync(db.ConnectionString, PendingEntries, PortableTenant)).IsEqualTo(4L);

        async Task<long> RunAsync(string workflow, string scope)
        {
            long before = PortableLaneCalls(counter);
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart(workflow, scope, count: 1));
            await Assert.That((await AttachAsync(runtime, workflow, scope)).Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            return PortableLaneCalls(counter) - before;
        }
    }

    /// <summary>
    /// A run also fails when the deadline of its next step passed before that step could begin. The step that just succeeded
    /// is then undone first: its ledger entry commits with the start of the rollback. The compensation of that step is a
    /// job or a function of the program.
    /// </summary>
    [Test]
    [Arguments(1, false)]
    [Arguments(2, false)]
    [Arguments(2, true)]
    public async Task AnExpiredNextStepUndoesTheStepThatJustSucceededFirst(int steps, bool byFunction)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls);
        string late = Dispatch("late", "finish", "finish", Result()).Replace(FarDeadline, "2001-01-01T00:00:00.000Z", StringComparison.Ordinal);
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, Flow(
            "late-flow",
            "s0",
            [
                .. Enumerable.Range(0, steps).Select(step => Dispatch(
                    string.Create(CultureInfo.InvariantCulture, $"s{step}"),
                    step == steps - 1 ? "late" : string.Create(CultureInfo.InvariantCulture, $"s{step + 1}"),
                    "finish",
                    Result(),
                    byFunction && step == steps - 1 ? UndoWithTen() : Undo(string.Create(CultureInfo.InvariantCulture, $"s{step}")))),
                late,
            ]));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("late-flow", "expired", count: 5));
        var finished = await AttachAsync(runtime, "late-flow", "expired");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        string expected = string.Join(' ', Enumerable.Range(0, byFunction ? steps - 1 : steps).Reverse().Select(static step => $"undo-s{step}"));
        await Assert.That(string.Join(' ', UndoCalls(calls))).IsEqualTo(expected);
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries, PortableTenant)).IsEqualTo((long)steps);
        await Assert.That(await CountAsync(db.ConnectionString, PendingEntries, PortableTenant)).IsEqualTo(0L);
        await Assert.That(await CountAsync(db.ConnectionString, CompletedRollbacks, PortableTenant)).IsEqualTo(1L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// The deadline of the next step passes after its plan and before the commit of the step that just succeeded. The commit
    /// keeps the ledger entry of that step and gives the lease on. The next step then does not begin, and the rollback
    /// undoes the step that succeeded.
    /// </summary>
    [Test]
    public async Task ANextStepWhoseDeadlinePassesDuringTheCommitDoesNotBegin()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls);
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, workflows: null);
        DateTimeOffset deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(8);
        string authored = deadline.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(Flow(
            "late-flow",
            "s0",
            Dispatch("s0", "late", "finish", Result(), Undo("s0")),
            Dispatch("late", "finish", "finish", Result()).Replace(FarDeadline, authored, StringComparison.Ordinal))));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await using var holderScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
        var holder = holderScope.Connection;
        await using var hold = await holder.BeginTransactionAsync();
        var held = new DeterministicLatch();
        runtime.BeforeStepCommitProbe = async ct =>
        {
            if (held.IsReleased)
            {
                return;
            }

            await using var lockRuns = new NpgsqlCommand("LOCK TABLE bifrost_server.workflow_run IN ACCESS EXCLUSIVE MODE", holder, hold);
            await lockRuns.ExecuteNonQueryAsync(ct);
            held.Release();
        };

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("late-flow", "passed", count: 5));
        await held.WaitAsync(TimeSpan.FromSeconds(30));
        await WaitForCountAsync(
            db.ConnectionString, "SELECT least(count(*), 1) FROM pg_stat_activity WHERE cardinality(pg_blocking_pids(pid)) > 0 AND $1 <> ''", 1);
        await Assert.That(DateTimeOffset.UtcNow).IsLessThan(deadline).Because("the plan must see a deadline that did not pass");
        await DeterministicLatch.PollUntilAsync(
            _ => Task.FromResult(DateTimeOffset.UtcNow > deadline + TimeSpan.FromMilliseconds(200)), TimeSpan.FromSeconds(20));
        await hold.RollbackAsync();
        var finished = await AttachAsync(runtime, "late-flow", "passed");

        await Assert.That(calls.Any(static call => call.Operation.StartsWith("late", StringComparison.Ordinal))).IsFalse()
            .Because(string.Join(' ', calls));
        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(string.Join(' ', UndoCalls(calls))).IsEqualTo("undo-s0");
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries, PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, PendingEntries, PortableTenant)).IsEqualTo(0L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A rollback after an operator restart undoes each effect that the program applied one time. The step at the restart
    /// point keeps its effect identity, so its memo answers and it has one ledger entry. A later step runs again as a new
    /// step with an effect of its own, so its first effect stays in the ledger and the rollback undoes both, newest first.
    /// A step before the restart point does not run again.
    /// </summary>
    [Test]
    [Arguments("s0", "undo-s1 undo-s1 undo-s0")]
    [Arguments("s1", "undo-s1 undo-s0")]
    public async Task ARollbackAfterARestartUndoesEachAppliedEffectOneTime(string from, string expected)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        var effects = new ConcurrentQueue<string>();
        int failing = 0;
        await using var worker = await StartUndoWorkerAsync(
            calls,
            hold: async (context, ct) =>
            {
                if (context.OperationKey.StartsWith("fail-", StringComparison.Ordinal))
                {
                    await Task.Delay(Interlocked.Increment(ref failing) == 1 ? Timeout.InfiniteTimeSpan : TimeSpan.Zero, ct);
                }
                else if (!context.OperationKey.StartsWith("undo", StringComparison.Ordinal))
                {
                    await context.ExecuteExternalEffectAsync(
                        "charge",
                        "account",
                        null,
                        _ =>
                        {
                            effects.Enqueue(context.OperationKey);
                            return ValueTask.FromResult(1);
                        },
                        ct);
                }
            });
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, SagaFlow(2));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("saga-flow", "again", count: 5));
        await WaitForCountAsync(db.ConnectionString, PendingEntries, 2);
        using (var entered = new CancellationTokenSource(TimeSpan.FromSeconds(30)))
        {
            while (Volatile.Read(ref failing) == 0)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(20), entered.Token);
            }
        }

        _ = await runtime.RestartWorkflowAsync(PortableTenant, "saga-flow", 1, "again", new ServerWorkflowRestartRequest { FromNode = from });
        var finished = await AttachAsync(runtime, "saga-flow", "again");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        string[] undone = UndoCalls(calls);
        await Assert.That(string.Join(' ', undone)).IsEqualTo(expected);
        await Assert.That(undone.Length).IsEqualTo(effects.Count).Because("Each applied effect is undone one time: " + string.Join(' ', effects));
        await Assert.That(await CountAsync(db.ConnectionString, LedgerEntries.Replace("count(*)", "count(DISTINCT l.effect_id)", StringComparison.Ordinal), PortableTenant))
            .IsEqualTo((long)effects.Count);
        await Assert.That(await CountAsync(db.ConnectionString, PendingEntries, PortableTenant)).IsEqualTo(0L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// An operator restart runs the step at the restart point again with the effect that it has, so its ledger entry is
    /// already stored. When the deadline of the next step then passed, the rollback begins in the commit of that step, and
    /// it still undoes the effect one time. The compensation is a job or a function of the program.
    /// </summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ARestartedStepWhoseNextStepExpiredIsUndoneOneTime(bool byFunction)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(
            calls,
            hold: static (context, ct) => context.OperationKey.StartsWith("late-", StringComparison.Ordinal) ? Task.Delay(Timeout.Infinite, ct) : Task.CompletedTask);
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, workflows: null);
        DateTimeOffset deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(8);
        string authored = deadline.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
        await PublishAndActivateAsync(server.BaseUri, PortableProgram(Flow(
            "late-flow",
            "s0",
            Dispatch("s0", "late", "finish", Result(), byFunction ? UndoWithTen() : Undo("s0")),
            Dispatch("late", "finish", "finish", Result()).Replace(FarDeadline, authored, StringComparison.Ordinal))));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("late-flow", "again", count: 5));
        await WaitForRunAsync(runtime, "late-flow", "again", static run => run.CurrentNode == "late");
        await Assert.That(await CountAsync(db.ConnectionString, PendingEntries, PortableTenant)).IsEqualTo(1L);
        var rest = deadline + TimeSpan.FromMilliseconds(500) - DateTimeOffset.UtcNow;
        await Task.Delay(rest > TimeSpan.Zero ? rest : TimeSpan.Zero);

        _ = await runtime.RestartWorkflowAsync(PortableTenant, "late-flow", 1, "again", new ServerWorkflowRestartRequest { FromNode = "s0" });
        var finished = await AttachAsync(runtime, "late-flow", "again");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(string.Join(' ', UndoCalls(calls))).IsEqualTo(byFunction ? string.Empty : "undo-s0").Because(string.Join(' ', calls));
        await Assert.That(StateCount(finished)).IsEqualTo(byFunction ? 10 : 1);
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries, PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, LedgerEntries, PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, CompletedRollbacks, PortableTenant)).IsEqualTo(1L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A compensation that states no deadline can begin at any time, so a retry after a delay of one hour runs. A
    /// compensation that states a deadline does not begin after it, and the rollback stays open.
    /// </summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ACompensationHasOnlyTheDeadlineThatItsProgramStates(bool stated)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls, static context => context.OperationKey == "undo-s0");
        const string far = "\"deadline\":{\"kind\":\"literal\",\"value\":{\"type\":\"instant\",\"value\":\"" + FarDeadline + "\"}},";
        string near = DateTimeOffset.UtcNow.AddMinutes(30).UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
        string undo = Undo("s0", """{"maxAttempts":2,"delay":"PT3600S"}""");
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, Flow(
            "saga-flow",
            "s0",
            Dispatch("s0", "fail", "finish", Result(), stated ? undo.Replace(FarDeadline, near, StringComparison.Ordinal) : undo.Replace(far, string.Empty, StringComparison.Ordinal)),
            Dispatch("fail", "finish", "finish", Result())));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("saga-flow", "delayed", count: 5));
        await WaitForCountAsync(db.ConnectionString, QueueRows + " AND not_before IS NOT NULL", 1);
        await Assert.That(UndoCalls(calls)).IsEquivalentTo(new[] { "undo-s0" });

        await LetOneHourPassAsync(db.ConnectionString);
        var finished = await AttachAsync(runtime, "saga-flow", "delayed");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(string.Join(' ', UndoCalls(calls))).IsEqualTo(stated ? "undo-s0" : "undo-s0 undo-s0:attempt-2");
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries, PortableTenant)).IsEqualTo(stated ? 0L : 1L);
        await Assert.That(await CountAsync(db.ConnectionString, OpenRollbacks, PortableTenant)).IsEqualTo(stated ? 1L : 0L);
    }

    /// <summary>
    /// A run that leaves a wait or a join for a step whose deadline passed fails, and its applied steps are undone, as after
    /// a step. The input of the wait and the first step of the rollback are one commit.
    /// </summary>
    [Test]
    [Arguments("sleep", false)]
    [Arguments("sleep", true)]
    [Arguments("signal", false)]
    [Arguments("signal-timeout", false)]
    [Arguments("approval", false)]
    [Arguments("approval", true)]
    [Arguments("fork", false)]
    public async Task AWaitThatLeadsToAnExpiredStepUndoesTheAppliedSteps(string wait, bool byFunction)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartUndoWorkerAsync(calls);
        string late = Dispatch("late", "finish", "finish", Result()).Replace(FarDeadline, "2001-01-01T00:00:00.000Z", StringComparison.Ordinal);
        string rest = wait switch
        {
            "sleep" => """{"kind":"Sleep","key":"rest","routes":[{"kind":"Next","label":"next","target":"late"}],"duration":{"kind":"literal","value":{"type":"duration","value":"PT0.05S"}}}""",
            "approval" => """
                {"kind":"Approval","key":"rest","approvalGrant":"acct.approve","routes":[
                 {"kind":"Approved","label":"approved","target":"late"},{"kind":"Rejected","label":"rejected","target":"finish"}]}
                """,
            "fork" => ForkNodes(2, "late"),
            _ => $$$$"""
                {"kind":"Signal","key":"rest","timeout":"{{{{(wait == "signal" ? "PT3600S" : "PT0.05S")}}}}","signal":{"signalName":"go","payloadSchema":"{{{{PortableSchema}}}}"},"routes":[
                 {"kind":"TimedOut","label":"timed-out","target":"late","expression":{{{{Field()}}}}},
                 {"kind":"Signaled","label":"signaled","target":"late","expression":{{{{Field()}}}}}]}
                """,
        };
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, Flow(
            "rest-flow", "s0", Dispatch("s0", wait == "fork" ? "split" : "rest", "finish", Result(), byFunction ? UndoWithTen() : Undo("s0")), rest, late));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("rest-flow", "waited", count: 5));
        if (wait is "signal" or "approval")
        {
            await WaitForRunAsync(runtime, "rest-flow", "waited", static run => run is { CurrentNode: "rest", Status: ServerWorkflowRunStatus.Waiting });
        }

        if (wait == "signal")
        {
            await runtime.SignalWorkflowAsync(PortableTenant, "rest-flow", 1, "waited", new ServerWorkflowSignalRequest
            {
                SignalName = "go",
                DeduplicationId = "go-1",
                Payload = JsonSerializer.SerializeToElement(new { count = 1, tags = Array.Empty<int>() }),
            });
        }
        else if (wait == "approval")
        {
            Guid approval = await PendingApprovalAsync(db.ConnectionString, PortableTenant, "waited");
            await runtime.DecideTenantApprovalAsync(
                PortableTenant, approval, Guid.NewGuid(), "approver-1", approved: true, new HashSet<string>(StringComparer.Ordinal) { "acct.approve" }, CancellationToken.None);
        }

        var finished = await AttachAsync(runtime, "rest-flow", "waited");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Failed).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(string.Join(' ', UndoCalls(calls))).IsEqualTo(byFunction ? string.Empty : "undo-s0");
        await Assert.That(StateCount(finished)).IsEqualTo(byFunction ? 10 : 1);
        await Assert.That(await CountAsync(db.ConnectionString, UndoneEntries, PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, CompletedRollbacks, PortableTenant)).IsEqualTo(1L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>Moves the instants that a parked rollback step stores one hour back, as if one hour passed.</summary>
    private static async Task LetOneHourPassAsync(string connectionString)
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        await using var command = source.CreateCommand(
            """
            WITH moved AS (
                UPDATE bifrost_server.workflow_run AS r
                SET staged_dispatch = r.staged_dispatch
                    || jsonb_build_object('u', to_jsonb((r.staged_dispatch->>'u')::timestamptz - interval '1 hour'))
                    || CASE WHEN (r.staged_dispatch->>'deadlineUtc')::timestamptz > now() + interval '100 years' THEN '{}'::jsonb
                            ELSE jsonb_build_object('deadlineUtc', to_jsonb((r.staged_dispatch->>'deadlineUtc')::timestamptz - interval '1 hour')) END
                WHERE r.tenant = $1 AND r.staged_dispatch ? 'u'
                RETURNING r.run_id)
            UPDATE bifrost_server.workflow_queue AS q
            SET not_before = q.not_before - interval '1 hour'
            FROM moved
            WHERE q.tenant = $1 AND q.not_before IS NOT NULL
            """);
        PgParamBuilder.For(command.Parameters).Text(PortableTenant);
        await Assert.That(await command.ExecuteNonQueryAsync()).IsEqualTo(1);
    }

    /// <summary>A compensation that is a function of the program and adds ten to the count.</summary>
    private static string UndoWithTen() => "\"compensation\":{\"key\":\"undo-last\",\"expression\":" + SetCount(Add(Field("count"), Integer(10))) + "}";

    private static string[] UndoCalls(ConcurrentQueue<(string Operation, int Attempt)> calls) =>
        [.. calls.Select(static call => call.Operation).Where(static operation => operation.StartsWith("undo", StringComparison.Ordinal))];

    /// <summary>The nodes of the checkpoints of a run in the order of their revisions, with a dash for the end.</summary>
    private static async Task<string?> CheckpointOrderAsync(string connectionString, string scope) =>
        await ReadTextAsync(
            connectionString,
            $"""
            SELECT string_agg(coalesce(c.node_key, '-'), ' ' ORDER BY c.revision)
            FROM bifrost_server.workflow_checkpoint AS c
            JOIN bifrost_server.workflow_run AS r ON r.run_id = c.run_id
            WHERE r.tenant = $1 AND r.scope = '{scope}'
            """,
            PortableTenant);

    /// <summary>The compensation of a step: the job <c>add</c> with the operation key <c>undo-</c> and the name of the step.</summary>
    private static string Undo(string step, string? retry = null, string? onSuccess = null) =>
        $$$$"""
        "compensation":{"key":"undo-{{{{step}}}}","dispatch":{"job":{"name":"add","version":1},"request":{{{{Field()}}}},
         "operation":{"kind":"literal","value":{"type":"string","value":"undo-{{{{step}}}}"}},
         "deadline":{"kind":"literal","value":{"type":"instant","value":"9000-01-01T00:00:00.000Z"}},"onSuccess":{{{{onSuccess ?? Result()}}}}{{{{(retry is null ? string.Empty : ",\"retry\":" + retry)}}}}}}
        """;

    /// <summary>The compensable steps <c>s0</c> and up, and then the step <c>fail</c>, which always fails, or <c>last</c>.</summary>
    private static string SagaFlow(int steps, string? retry = null, bool fails = true)
    {
        string end = fails ? "fail" : "last";
        return Flow(
            "saga-flow",
            "s0",
            [
                .. Enumerable.Range(0, steps).Select(step => Dispatch(
                    string.Create(CultureInfo.InvariantCulture, $"s{step}"),
                    step == steps - 1 ? end : string.Create(CultureInfo.InvariantCulture, $"s{step + 1}"),
                    "finish",
                    Result(),
                    Undo(string.Create(CultureInfo.InvariantCulture, $"s{step}"), retry))),
                Dispatch(end, "finish", "finish", Result()),
            ]);
    }

    /// <summary>
    /// A worker whose <c>add</c> adds one to the count. The operation <c>fail-</c> always fails.
    /// </summary>
    /// <param name="calls">Each call in the order in which it began.</param>
    /// <param name="fails">More calls that fail, or null.</param>
    /// <param name="hold">Work of the call before its result, or null.</param>
    /// <param name="invalid">The calls whose result does not fit the schema, or null.</param>
    private static Task<RunningApp> StartUndoWorkerAsync(
        ConcurrentQueue<(string Operation, int Attempt)> calls,
        Func<HandlerAttemptContext, bool>? fails = null,
        Func<HandlerAttemptContext, CancellationToken, Task>? hold = null,
        Func<HandlerAttemptContext, bool>? invalid = null) =>
        StartSdkWorkerAsync("undo-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, async (context, input, ct) =>
            {
                calls.Enqueue((context.OperationKey, context.Attempt));
                if (hold is not null)
                {
                    await hold(context, ct);
                }

                if (context.OperationKey.StartsWith("fail-", StringComparison.Ordinal) || fails?.Invoke(context) == true)
                {
                    throw new InvalidOperationException("The call fails.");
                }

                return invalid?.Invoke(context) == true
                    ? JsonSerializer.SerializeToElement(new { count = "not a number" })
                    : JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt32() + 1, tags = Array.Empty<int>() });
            }, PortableSchema, PortableSchema));
}
