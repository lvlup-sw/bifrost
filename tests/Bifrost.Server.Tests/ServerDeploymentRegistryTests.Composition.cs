// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.Composition.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Tests.Shared;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The server runs the forks and the subworkflows of a published program: each arm and each child is a run with its
/// own steps on a worker, and the parent waits for them with no lease and no pool place.
/// </summary>
public sealed partial class ServerDeploymentRegistryTests
{
    /// <summary>The value that the join of <see cref="ForkNodes"/> adds for an arm that did not succeed.</summary>
    private const int FailedArm = 1000;

    private const string HeldPlaces = "SELECT count(*) FROM bifrost_server.workflow_slot WHERE tenant = $1";
    private const string PendingSignals = "SELECT count(*) FROM bifrost_server.workflow_signal_cursor WHERE tenant = $1 AND status = 'Pending'";
    private const string QueueRows = "SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1";
    private const string OpenBarriers = "SELECT count(*) FROM bifrost_server.workflow_join_barrier WHERE tenant = $1 AND NOT joined";
    private const string JoinedBarriers = "SELECT count(*) FROM bifrost_server.workflow_join_barrier WHERE tenant = $1 AND joined AND remaining_arms = 0";
    private const string ArmOutcomes =
        "SELECT count(*) FROM bifrost_server.workflow_arm_outcome AS a JOIN bifrost_server.workflow_join_barrier AS b ON b.barrier_id = a.barrier_id WHERE b.tenant = $1";
    private const string ChildLinks = "SELECT count(*) FROM bifrost_server.workflow_child_link WHERE parent_tenant = $1";
    private const string SettledLinks = "SELECT count(*) FROM bifrost_server.workflow_child_link WHERE parent_tenant = $1 AND terminal_outcome IS NOT NULL";
    private const string ConsumedLinks = "SELECT count(*) FROM bifrost_server.workflow_child_link WHERE parent_tenant = $1 AND consumed_by_wait_id IS NOT NULL";

    /// <summary>
    /// Each arm of a fork runs its step on the worker one time, the join merges all arms one time, and the store holds one
    /// barrier with one outcome for each arm. The fork is the entry node, or it comes after a step.
    /// </summary>
    [Test]
    [Arguments(4, true)]
    [Arguments(8, true)]
    [Arguments(4, false)]
    [Arguments(8, false)]
    public async Task AForkRunsEachArmOnTheWorkerAndJoinsOneTime(int arms, bool asEntry)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var calls = new ConcurrentQueue<string>();
        await using var worker = await StartCompositionWorkerAsync((context, _) =>
        {
            calls.Enqueue(context.OperationKey);
            return ValueTask.CompletedTask;
        });
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, ForkFlow(arms, asEntry));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("fork-flow", "forked", count: 5));
        var finished = await AttachAsync(runtime, "fork-flow", "forked");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        int seed = asEntry ? 5 : 6;
        await Assert.That(StateCount(finished)).IsEqualTo(arms * (seed + 1));
        string[] expected = [.. Enumerable.Range(0, arms).Select(arm => string.Create(CultureInfo.InvariantCulture, $"arm{arm}-{seed}"))];
        await Assert.That(calls.Where(static call => call.StartsWith("arm", StringComparison.Ordinal)).ToArray()).IsEquivalentTo(expected);
        await Assert.That(await CountAsync(db.ConnectionString, JoinedBarriers, PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, OpenBarriers, PortableTenant)).IsEqualTo(0L);
        await Assert.That(await CountAsync(db.ConnectionString, ArmOutcomes + " AND a.outcome = 'Completed'", PortableTenant)).IsEqualTo((long)arms);
        await Assert.That(await CountAsync(db.ConnectionString, RunsWith("Succeeded"), PortableTenant)).IsEqualTo(arms + 1L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
        await Assert.That(runtime.RemoteBindingBatchCount).IsEqualTo(0L);
    }

    /// <summary>A fork inside a loop makes a new barrier and new arms in each iteration, and the arms do not count the iterations of the parent.</summary>
    [Test]
    public async Task AForkInsideALoopJoinsInEachIteration()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        string flow = Flow(
            "loop-flow",
            "again",
            """
            {"kind":"Loop","key":"again","maxIterations":3,"routes":[
             {"kind":"Iterate","label":"more","target":"split","expression":{"kind":"literal","value":{"type":"boolean","value":true}}},
             {"kind":"Exit","label":"done","target":"finish"}]}
            """,
            ForkNodes(2, "again"));
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, flow);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("loop-flow", "looped", count: 0));
        var finished = await AttachAsync(runtime, "loop-flow", "looped");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(14).Because("Each iteration makes two times the count plus one: 2, 6, 14.");
        await Assert.That(await CountAsync(db.ConnectionString, JoinedBarriers, PortableTenant)).IsEqualTo(3L);
        await Assert.That(await CountAsync(db.ConnectionString, ArmOutcomes, PortableTenant)).IsEqualTo(6L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// An arm that fails does not end the parent. The join waits for all arms and gives the merge function the outcome of
    /// each arm, so the program decides what a failed arm means. An arm uses the retry policy of its dispatch first. When
    /// the failure route of the arm goes to the join, the program handled the failure in the arm, and the arm succeeds
    /// with the state of that route.
    /// </summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AFailedArmReachesTheMergeWithItsOutcomeAfterItsRetries(bool handledInTheArm)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var attempts = new ConcurrentQueue<(string Operation, int Attempt)>();
        await using var worker = await StartCompositionWorkerAsync((context, _) =>
        {
            attempts.Enqueue((context.OperationKey, context.Attempt));
            return context.OperationKey switch
            {
                "arm1-5" => throw new InvalidOperationException("The arm always fails."),
                "arm2-5" when context.Attempt == 1 => throw new InvalidOperationException("The first attempt of the arm fails."),
                _ => ValueTask.CompletedTask,
            };
        });
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, ForkFlow(4, asEntry: true, failure: handledInTheArm ? "gather" : "finish", retry: """{"maxAttempts":3,"delay":"PT0.05S"}"""));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("fork-flow", "failing-arm", count: 5));
        var finished = await AttachAsync(runtime, "fork-flow", "failing-arm");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo((handledInTheArm ? 0 : FailedArm) + (3 * 6));
        await Assert.That(attempts.Where(static call => call.Operation == "arm0-5").Select(static call => call.Attempt).ToArray()).IsEquivalentTo(new[] { 1 });
        await Assert.That(attempts.Where(static call => call.Operation == "arm1-5").Select(static call => call.Attempt).ToArray()).IsEquivalentTo(new[] { 1, 2, 3 });
        await Assert.That(attempts.Where(static call => call.Operation == "arm2-5").Select(static call => call.Attempt).ToArray()).IsEquivalentTo(new[] { 1, 2 });
        await Assert.That(await CountAsync(db.ConnectionString, ArmOutcomes + $" AND a.outcome = '{(handledInTheArm ? "Completed" : "Failed")}' AND a.arm_index = 1", PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, ArmOutcomes + " AND a.outcome = 'Completed' AND a.arm_index <> 1", PortableTenant)).IsEqualTo(3L);
        await Assert.That(await CountAsync(db.ConnectionString, JoinedBarriers, PortableTenant)).IsEqualTo(1L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A child that succeeds gives its state to the completion of the subworkflow node, and a child that fails ends its
    /// parent with a failure. In both cases the parent consumed one settled link. The node is the entry, or it comes after
    /// a step.
    /// </summary>
    [Test]
    [Arguments(true, true)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task ASubworkflowEndsWithTheOutcomeOfItsChild(bool succeeds, bool asEntry)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync((context, _) =>
            succeeds || !context.OperationKey.StartsWith("child", StringComparison.Ordinal)
                ? ValueTask.CompletedTask
                : throw new InvalidOperationException("The step of the child always fails."));
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, SubworkflowFlow(asEntry));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("parent-flow", "with-child", count: 5));
        var finished = await AttachAsync(runtime, "parent-flow", "with-child");

        await Assert.That(finished.Status)
            .IsEqualTo(succeeds ? ServerWorkflowRunStatus.Succeeded : ServerWorkflowRunStatus.Failed)
            .Because(await DecisionFailuresAsync(db.ConnectionString));
        if (succeeds)
        {
            await Assert.That(StateCount(finished)).IsEqualTo(asEntry ? 7 : 8).Because("The child adds one, and the step after it adds one.");
        }

        await Assert.That(await CountAsync(db.ConnectionString, ChildLinks, PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, ConsumedLinks + $" AND terminal_outcome = '{(succeeds ? "Completed" : "Failed")}'", PortableTenant)).IsEqualTo(1L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
        await Assert.That(runtime.RemoteBindingBatchCount).IsEqualTo(0L);
    }

    /// <summary>
    /// The first position of a child can be any node: an end, a wait, a fork or a subworkflow, and an arm can end with no
    /// dispatch. The pool that claims the new run plans that position. A child that calls a child is a tree of runs.
    /// </summary>
    [Test]
    public async Task AChildCanBeginAtAnEndAWaitAForkOrASubworkflow()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        string nap = """{"kind":"Sleep","key":"nap","routes":[{"kind":"Next","label":"next","target":"work"}],"duration":{"kind":"literal","value":{"type":"duration","value":"PT0.05S"}}}""";
        string workflows = string.Join(
            ',',
            Flow("child-end", "finish"),
            Flow("child-sleep", "nap", nap, Dispatch("work", "finish", "finish", Result())),
            Flow("child-rest", "nap", """{"kind":"Sleep","key":"nap","routes":[{"kind":"Next","label":"next","target":"finish"}],"duration":{"kind":"literal","value":{"type":"duration","value":"PT0.05S"}}}"""),
            Flow("child-fork", "split", ForkNodes(2, "finish")),
            Flow("child-call", "inner", Call("inner", "child-fork", "finish")),
            Flow(
                "tree-flow",
                "end",
                Call("end", "child-end", "sleep"),
                Call("sleep", "child-sleep", "rest"),
                Call("rest", "child-rest", "fork"),
                Call("fork", "child-fork", "nested"),
                Call("nested", "child-call", "split"),
                """{"kind":"Fork","key":"split","routes":[{"kind":"Next","label":"steps","target":"in-arm"},{"kind":"Next","label":"works","target":"arm-work"}]}""",
                "{\"kind\":\"Step\",\"key\":\"in-arm\",\"routes\":[{\"kind\":\"Next\",\"label\":\"next\",\"target\":\"gather\"}],\"expression\":" + SetCount(Add(Field("count"), Integer(1))) + "}",
                Dispatch("arm-work", "gather", "gather", Result()),
                Join(["in-arm", "arm-work"], "finish")));
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, workflows);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("tree-flow", "tree", count: 0));
        var finished = await AttachAsync(runtime, "tree-flow", "tree");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(22).Because("0, then 1, then 2 * 2 = 4, then 2 * 5 = 10, then two arms of 11.");
        await Assert.That(await CountAsync(db.ConnectionString, ChildLinks, PortableTenant)).IsEqualTo(6L);
        await Assert.That(await CountAsync(db.ConnectionString, ConsumedLinks, PortableTenant)).IsEqualTo(6L);
        await Assert.That(await CountAsync(db.ConnectionString, JoinedBarriers, PortableTenant)).IsEqualTo(3L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A signal, the timeout of a signal, an approval, a due sleep and a stored signal can each move a run into a fork. The
    /// input and the start of the arms are one commit, so the signal is consumed one time.
    /// </summary>
    [Test]
    public async Task AWaitInputCanMoveARunIntoAFork()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        static string Wait(string timeout) => $$$$"""
            {"kind":"Signal","key":"wait","timeout":"{{{{timeout}}}}","signal":{"signalName":"go","payloadSchema":"{{{{PortableSchema}}}}"},"routes":[
             {"kind":"TimedOut","label":"timed-out","target":"split","expression":{{{{Field()}}}}},
             {"kind":"Signaled","label":"signaled","target":"split","expression":{{{{SetCount("{\"kind\":\"field\",\"input\":\"payload\",\"path\":[\"count\"]}")}}}}}]}
            """;
        const string nap = """{"kind":"Sleep","key":"nap","routes":[{"kind":"Next","label":"next","target":"split"}],"duration":{"kind":"literal","value":{"type":"duration","value":"PT0.05S"}}}""";
        const string gate = """{"kind":"Approval","key":"gate","approvalGrant":"acct.approve","routes":[{"kind":"Approved","label":"approved","target":"split"},{"kind":"Rejected","label":"rejected","target":"finish"}]}""";
        string workflows = string.Join(
            ',',
            Flow("signal-flow", "wait", Wait("PT3600S"), ForkNodes(2, "finish")),
            Flow("late-flow", "wait", Wait("PT0.05S"), ForkNodes(2, "finish")),
            Flow("sleep-flow", "nap", nap, ForkNodes(2, "finish")),
            Flow("gate-flow", "gate", gate, ForkNodes(2, "finish")));
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, workflows);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        static ServerWorkflowSignalRequest Go(string id, int count) => new()
        {
            SignalName = "go",
            DeduplicationId = id,
            Payload = JsonSerializer.SerializeToElement(new { count, tags = Array.Empty<int>() }),
        };

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("signal-flow", "delivered", count: 0));
        await runtime.SignalWorkflowAsync(PortableTenant, "signal-flow", 1, "delivered", Go("go-1", 7));
        await runtime.SignalWithStartWorkflowAsync(PortableTenant, new ServerWorkflowSignalWithStartRequest
        {
            WorkflowName = "signal-flow",
            WorkflowVersion = 1,
            Scope = "with-start",
            InitialState = PortableStart("signal-flow", "with-start", count: 0).InitialState,
            SignalName = "go",
            SignalDeduplicationId = "go-2",
            SignalPayload = Go("go-2", 9).Payload,
        });
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("sleep-flow", "slept", count: 3));
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("gate-flow", "approved", count: 4));
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("late-flow", "timed-out", count: 5));
        Guid approval = await PendingApprovalAsync(db.ConnectionString, PortableTenant, "approved");
        var decided = await runtime.DecideTenantApprovalAsync(
            PortableTenant, approval, Guid.NewGuid(), "approver-1", approved: true, new HashSet<string>(StringComparer.Ordinal) { "acct.approve" }, CancellationToken.None);
        await Assert.That(decided.Match(static _ => true, static _ => false, static _ => false, static () => false, static () => false)).IsTrue();

        foreach (var (workflow, scope, expected) in new[] { ("signal-flow", "delivered", 16), ("signal-flow", "with-start", 20), ("sleep-flow", "slept", 8), ("gate-flow", "approved", 10), ("late-flow", "timed-out", 12) })
        {
            var finished = await AttachAsync(runtime, workflow, scope);
            await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
            await Assert.That(StateCount(finished)).IsEqualTo(expected);
        }

        await Assert.That(await CountAsync(db.ConnectionString, JoinedBarriers, PortableTenant)).IsEqualTo(5L);
        await Assert.That(await CountAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_signal WHERE tenant = $1 AND consumed", PortableTenant)).IsEqualTo(2L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// One claimed page has timeouts that go to a step and timeouts that go to a fork. The timeouts of the steps commit in
    /// one call. Each fork commits its timeout and its arms in its own transaction. Each run continues one time.
    /// </summary>
    [Test]
    public async Task ADuePageCanMoveSomeRunsToAStepAndOthersIntoAFork()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        int calls = 0;
        await using var worker = await StartCompositionWorkerAsync((_, _) =>
        {
            Interlocked.Increment(ref calls);
            return ValueTask.CompletedTask;
        });
        static string Wait(string target) => $$$$"""
            {"kind":"Signal","key":"wait","timeout":"PT3600S","signal":{"signalName":"go","payloadSchema":"{{{{PortableSchema}}}}"},"routes":[
             {"kind":"TimedOut","label":"timed-out","target":"{{{{target}}}}","expression":{{{{Field()}}}}},
             {"kind":"Signaled","label":"signaled","target":"finish","expression":{{{{Field()}}}}}]}
            """;
        await using var server = await StartRetryHostAsync(
            db.ConnectionString,
            worker,
            Flow("late-step", "wait", Wait("work"), Dispatch("work", "finish", "finish", Result())) + "," + Flow("late-fork", "wait", Wait("split"), ForkNodes(2, "finish")),
            static opts => opts.EnableBackgroundRecovery = false);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var runs = Enumerable.Range(0, 6).Select(static index => (Workflow: index % 2 == 0 ? "late-step" : "late-fork", Scope: $"m{index}")).ToArray();
        foreach (var (workflow, scope) in runs)
        {
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart(workflow, scope, count: 3));
        }

        await Assert.That(await MakePortableWaitsDueAsync(db.ConnectionString)).IsEqualTo(6);

        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        await ServerSweepLoop.RunWhileAsync(
            runtime,
            async () =>
            {
                foreach (var (workflow, scope) in runs)
                {
                    var finished = await AttachAsync(runtime, workflow, scope);
                    await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
                    await Assert.That(StateCount(finished)).IsEqualTo(workflow == "late-step" ? 4 : 8);
                }
            },
            limit.Token);

        await Assert.That(await CountAsync(
            db.ConnectionString,
            "SELECT count(DISTINCT resolved_at) FROM bifrost_server.workflow_signal_cursor WHERE tenant = $1 AND status = 'TimedOut'",
            PortableTenant)).IsEqualTo(4L).Because("One commit for the three steps, and one for each fork.");
        await Assert.That(await CountAsync(db.ConnectionString, JoinedBarriers, PortableTenant)).IsEqualTo(3L);
        await Assert.That(Volatile.Read(ref calls)).IsEqualTo(9);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A parent that waits holds no place, so 200 parents wait on a pool of 128 places while their children hold all of
    /// the places. All of them complete after the children go on.
    /// </summary>
    [Test]
    public async Task MoreParentsThanPlacesWaitAndComplete()
    {
        const int parents = 200;
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var worker = await StartCompositionWorkerAsync((_, ct) => new ValueTask(release.Task.WaitAsync(ct)));
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, ForkFlow(2, asEntry: true), static opts => opts.DefaultPoolCapacity = 128);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        try
        {
            await Parallel.ForAsync(0, parents, new ParallelOptions { MaxDegreeOfParallelism = 16 }, async (index, ct) =>
                await runtime.StartWorkflowAsync(PortableTenant, PortableStart("fork-flow", Parent(index), count: index), cancellationToken: ct));
            await WaitForCountAsync(db.ConnectionString, OpenBarriers, parents);
            await WaitForCountAsync(db.ConnectionString, HeldPlaces, 128);
            await Assert.That(await CountAsync(
                db.ConnectionString, HeldPlaces + " AND scope LIKE 'wf:fork-flow@1:parent-%' AND scope NOT LIKE '%fork:%'", PortableTenant)).IsEqualTo(0L);
        }
        finally
        {
            release.TrySetResult();
        }

        for (int index = 0; index < parents; index++)
        {
            var finished = await AttachAsync(runtime, "fork-flow", Parent(index), seconds: 120);
            await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(StateCount(finished)).IsEqualTo(2 * (index + 1));
        }

        await Assert.That(await CountAsync(db.ConnectionString, JoinedBarriers, PortableTenant)).IsEqualTo((long)parents);
        await Assert.That(await CountAsync(db.ConnectionString, ArmOutcomes, PortableTenant)).IsEqualTo(2L * parents);
        await AssertNothingIsHeldAsync(db.ConnectionString);

        static string Parent(int index) => string.Create(CultureInfo.InvariantCulture, $"parent-{index}");
    }

    /// <summary>
    /// A server that stops after a child or the last arm committed its end, and before the parent took the result, loses
    /// nothing: the end wrote the wake of the parent in its own commit, and the next server serves it.
    /// </summary>
    [Test]
    [Arguments("fork-flow")]
    [Arguments("parent-flow")]
    [RecoveryCase("AwaitingParticipants", CountHost.Server)]
    public async Task ARestartBetweenTheEndOfAChildAndTheWakeOfItsParentLosesNothing(string workflow)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var worker = await StartCompositionWorkerAsync((_, ct) => new ValueTask(release.Task.WaitAsync(ct)));
        string workflows = workflow == "fork-flow" ? ForkFlow(4, asEntry: true) : SubworkflowFlow(asEntry: true);
        string settled = workflow == "fork-flow" ? ArmOutcomes : SettledLinks;
        await using (var holderScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var holder = holderScope.Connection;
            await using var first = await StartRetryHostAsync(db.ConnectionString, worker, workflows, static opts => opts.StepLeaseDuration = TimeSpan.FromMilliseconds(500));
            await first.App.Services.GetRequiredService<ServerWorkflowRuntime>()
                .StartWorkflowAsync(PortableTenant, PortableStart(workflow, "restarted", count: 5));
            await using var hold = await holder.BeginTransactionAsync();
            await using (var lockParent = new NpgsqlCommand(
                "SELECT 1 FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = 'restarted' FOR UPDATE", holder, hold))
            {
                PgParamBuilder.For(lockParent.Parameters).Text(PortableTenant);
                await lockParent.ExecuteNonQueryAsync();
            }

            release.TrySetResult();
            await WaitForCountAsync(db.ConnectionString, settled, workflow == "fork-flow" ? 4 : 1);
            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(first.App);
            await hold.RollbackAsync();
        }

        await Assert.That(await CountAsync(
            db.ConnectionString, "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = 'restarted' AND status = 'Waiting'", PortableTenant)).IsEqualTo(1L);
        await using var second = await StartPortableHostAsync(db.ConnectionString, counter: null);
        var finished = await AttachAsync(second.App.Services.GetRequiredService<ServerWorkflowRuntime>(), workflow, "restarted");
        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(workflow == "fork-flow" ? 24 : 7);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A server that stops while the arms run leaves their leases, and the next server runs the arms again when the leases
    /// expire. The parent, which holds no lease, needs no recovery, and each arm still counts one time.
    /// </summary>
    [Test]
    public async Task ARestartWhileTheArmsRunJoinsOneTime()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int entered = 0;
        await using var worker = await StartCompositionWorkerAsync((_, ct) =>
        {
            Interlocked.Increment(ref entered);
            return new ValueTask(release.Task.WaitAsync(ct));
        });
        await using (var first = await StartRetryHostAsync(
            db.ConnectionString, worker, ForkFlow(4, asEntry: true), static opts => opts.StepLeaseDuration = TimeSpan.FromMilliseconds(500)))
        {
            first.ShutdownMode = ShutdownMode.SimulatedCrash;
            await first.App.Services.GetRequiredService<ServerWorkflowRuntime>()
                .StartWorkflowAsync(PortableTenant, PortableStart("fork-flow", "restarted", count: 5));
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            while (Volatile.Read(ref entered) < 4)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(20), timeout.Token);
            }
        }

        release.TrySetResult();
        await using var second = await StartPortableHostAsync(db.ConnectionString, counter: null);
        var finished = await AttachAsync(second.App.Services.GetRequiredService<ServerWorkflowRuntime>(), "fork-flow", "restarted");
        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(24);
        await Assert.That(await CountAsync(db.ConnectionString, ArmOutcomes, PortableTenant)).IsEqualTo(4L);
        await Assert.That(await CountAsync(db.ConnectionString, JoinedBarriers, PortableTenant)).IsEqualTo(1L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A second end of the same arm or of the same child changes nothing: the first outcome stays, the arm counts one
    /// time, and the parent does not go on before its last arm.
    /// </summary>
    [Test]
    public async Task ASecondEndOfAnArmOrAChildIsIgnored()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var worker = await StartCompositionWorkerAsync((context, ct) =>
            context.OperationKey == "arm1-5" ? new ValueTask(release.Task.WaitAsync(ct)) : ValueTask.CompletedTask);
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, ForkFlow(2, asEntry: true) + "," + SubworkflowFlow(asEntry: true));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("parent-flow", "consumed", count: 5));
        var consumed = await AttachAsync(runtime, "parent-flow", "consumed");
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("fork-flow", "duplicated", count: 5));
        await WaitForCountAsync(db.ConnectionString, ArmOutcomes, 1);

        await SettleAgainAsync(db.ConnectionString);

        await Assert.That(await CountAsync(db.ConnectionString, OpenBarriers + " AND remaining_arms = 1", PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, ArmOutcomes + " AND a.outcome = 'Completed'", PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, ConsumedLinks + " AND terminal_outcome = 'Completed'", PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, QueueRows, PortableTenant)).IsEqualTo(0L);
        release.TrySetResult();
        var finished = await AttachAsync(runtime, "fork-flow", "duplicated");
        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(12);
        var after = await runtime.QueryWorkflowStateAsync(PortableTenant, "parent-flow", 1, "consumed");
        await Assert.That(after!.Revision).IsEqualTo(consumed.Revision);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A parent that is cancelled while it waits stays cancelled. Its arms end on their own, their results reach no
    /// one, and no place, lease or queue row stays.
    /// </summary>
    [Test]
    public async Task ACancelledParentStaysCancelledWhenItsArmsEnd()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var worker = await StartCompositionWorkerAsync((_, ct) => new ValueTask(release.Task.WaitAsync(ct)));
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, ForkFlow(4, asEntry: true));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var started = await runtime.StartWorkflowAsync(PortableTenant, PortableStart("fork-flow", "cancelled", count: 5));
        await WaitForCountAsync(db.ConnectionString, HeldPlaces, 4);

        await ExecuteAlertSetupAsync(
            db.ConnectionString,
            "UPDATE bifrost_server.workflow_run SET status = 'Cancelled', revision = revision + 1 WHERE run_id = $1",
            started.RunId);
        release.TrySetResult();
        await WaitForCountAsync(db.ConnectionString, ArmOutcomes, 4);
        await WaitForCountAsync(db.ConnectionString, HeldPlaces, 0);
        await WaitForCountAsync(db.ConnectionString, QueueRows, 0);

        var parent = await runtime.QueryWorkflowStateAsync(PortableTenant, "fork-flow", 1, "cancelled");
        await Assert.That(parent!.Status).IsEqualTo(ServerWorkflowRunStatus.Cancelled);
        await Assert.That(StateCount(parent)).IsEqualTo(5);
        await Assert.That(await CountAsync(db.ConnectionString, JoinedBarriers, PortableTenant)).IsEqualTo(0L);
    }

    /// <summary>
    /// An operator cannot pause or restart a parent while its arms run, because a new generation would lose their
    /// results. An arm that is in review holds the join, and when an operator abandons it, the join gets a cancelled arm.
    /// </summary>
    [Test]
    public async Task AnOperatorAbandonsAnArmInReviewAndTheParentGoesOn()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        string missing = SetCount("{\"kind\":\"binary\",\"op\":\"index\",\"left\":" + Result("tags") + ",\"right\":" + Integer(3) + "}");
        string flow = Flow(
            "review-arm-flow",
            "before",
            Dispatch("before", "split", "finish", Result()),
            """{"kind":"Fork","key":"split","routes":[{"kind":"Next","label":"good","target":"arm0"},{"kind":"Next","label":"broken","target":"arm1"}]}""",
            Dispatch("arm0", "gather", "gather", Result()),
            Dispatch("arm1", "gather", "gather", missing),
            Join(["arm0", "arm1"], "finish"));
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, flow);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("review-arm-flow", "held", count: 5));
        await WaitForCountAsync(db.ConnectionString, RunsWith("ReviewRequired"), 1);
        await WaitForCountAsync(db.ConnectionString, ArmOutcomes, 1);

        await Assert.That(async () => await runtime.PauseWorkflowAsync(PortableTenant, "review-arm-flow", 1, "held")).Throws<WorkflowOperatorConflictException>();
        await Assert.That(async () => await runtime.RestartWorkflowAsync(
            PortableTenant, "review-arm-flow", 1, "held", new ServerWorkflowRestartRequest { FromNode = "before" })).Throws<WorkflowOperatorConflictException>();
        var waiting = await runtime.QueryWorkflowStateAsync(PortableTenant, "review-arm-flow", 1, "held");
        await Assert.That(waiting!.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(waiting.Generation).IsEqualTo(1L);

        string arm = (await ReadTextAsync(db.ConnectionString, "SELECT scope FROM bifrost_server.workflow_run WHERE tenant = $1 AND status = 'ReviewRequired'", PortableTenant))!;
        _ = await runtime.AbandonWorkflowAsync(
            PortableTenant,
            "operator-1",
            new Bifrost.Contracts.Generated.RunAbandonRequestV1 { WorkflowName = "review-arm-flow", WorkflowVersion = 1, Scope = arm, ExpectedGeneration = 1, Reason = "The arm cannot go on." });
        var finished = await AttachAsync(runtime, "review-arm-flow", "held");
        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(FailedArm + 7);
        await Assert.That(await CountAsync(db.ConnectionString, ArmOutcomes + " AND a.outcome = 'Cancelled'", PortableTenant)).IsEqualTo(1L);
        await Assert.That(async () => await runtime.RestartWorkflowAsync(
            PortableTenant, "review-arm-flow", 1, "held", new ServerWorkflowRestartRequest { FromNode = "split" })).Throws<WorkflowOperatorConflictException>();
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// An external effect moves the lease of its step from the workflow store to the allocator. The step before a fork,
    /// each arm and each child use such an effect here, and the forks and the settlements still commit one time.
    /// </summary>
    [Test]
    public async Task StepsWithAnExternalEffectForkJoinAndSettle()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        int effects = 0;
        await using var worker = await StartCompositionWorkerAsync(async (context, ct) =>
            await context.ExecuteExternalEffectAsync("charge", "account", null, _ => ValueTask.FromResult(Interlocked.Increment(ref effects)), ct));
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, ForkFlow(4, asEntry: false) + "," + SubworkflowFlow(asEntry: false));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("fork-flow", "effects", count: 5));
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("parent-flow", "effects", count: 5));
        var forked = await AttachAsync(runtime, "fork-flow", "effects");
        var called = await AttachAsync(runtime, "parent-flow", "effects");

        await Assert.That(forked.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(forked)).IsEqualTo(28);
        await Assert.That(called.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(called)).IsEqualTo(8);
        await Assert.That(Volatile.Read(ref effects)).IsEqualTo(8);
        await Assert.That(await CountAsync(db.ConnectionString, JoinedBarriers, PortableTenant)).IsEqualTo(1L);
        await Assert.That(await CountAsync(db.ConnectionString, ConsumedLinks, PortableTenant)).IsEqualTo(1L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// Arms start from the queue of their pool. A pool that admits work only through the allocator has no such queue, so
    /// a run that reaches a fork there goes to review with the evidence, and a run that begins at a fork is refused and
    /// nothing is stored.
    /// </summary>
    [Test]
    public async Task AForkInAPoolWithNoQueueGoesToReviewOrIsRefusedAtTheStart()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, ForkFlow(2, asEntry: false) + "," + Flow("entry-flow", "split", ForkNodes(2, "finish")));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.AdmitThroughAllocatorOnly = true;

        await Assert.That(async () => await runtime.StartWorkflowAsync(PortableTenant, PortableStart("entry-flow", "refused", count: 5)))
            .Throws<InvalidOperationException>();
        await Assert.That(await runtime.QueryWorkflowStateAsync(PortableTenant, "entry-flow", 1, "refused")).IsNull();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("fork-flow", "reviewed", count: 5));
        var reviewed = await AttachAsync(runtime, "fork-flow", "reviewed");
        await Assert.That(reviewed.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(await DecisionFailuresAsync(db.ConnectionString)).Contains("split");
        await Assert.That(await CountAsync(db.ConnectionString, OpenBarriers, PortableTenant)).IsEqualTo(0L);
    }

    /// <summary>
    /// The scope of a child and of an arm names the link or the barrier that its end settles. A caller cannot start a run
    /// with such a scope, because the end of that run would settle the wait of a parent.
    /// </summary>
    [Test]
    public async Task AStartWithTheScopeOfAChildOrAnArmIsRefused()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var worker = await StartCompositionWorkerAsync((_, ct) => new ValueTask(release.Task.WaitAsync(ct)));
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, ForkFlow(2, asEntry: true) + "," + SubworkflowFlow(asEntry: true) + "," + Flow("ends-flow", "finish"));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("fork-flow", "parent", count: 5));
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("parent-flow", "parent", count: 5));

        foreach (string workflow in new[] { "fork-flow", "child-flow" })
        {
            string scope = (await ReadTextAsync(
                db.ConnectionString, $"SELECT max(scope) FROM bifrost_server.workflow_run WHERE tenant = $1 AND workflow_name = '{workflow}' AND scope <> 'parent'", PortableTenant))!;
            await Assert.That(async () => await runtime.StartWorkflowAsync(PortableTenant, PortableStart("ends-flow", scope, count: 1))).Throws<ArgumentException>();
        }

        await Assert.That(await CountAsync(db.ConnectionString, ArmOutcomes, PortableTenant)).IsEqualTo(0L);
        await Assert.That(await CountAsync(db.ConnectionString, SettledLinks, PortableTenant)).IsEqualTo(0L);
        release.TrySetResult();
        await Assert.That((await AttachAsync(runtime, "fork-flow", "parent")).Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That((await AttachAsync(runtime, "parent-flow", "parent")).Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
    }

    /// <summary>
    /// A first-child call keeps at most two children alive: when the parent takes one, the selection starts the next in the
    /// same commit that consumes the settled link. The parent ends its call when all three are folded. A selection that is
    /// complete at once starts no child, and the run goes on.
    /// The children give 2, 11 and 101, so each count of the parent names the children that it took.
    /// </summary>
    [Test]
    public async Task AFirstChildCallRefillsItsChildrenAndFoldsEachOneTime()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        int live = 0;
        int most = 0;
        await using var worker = await StartCompositionWorkerAsync(async (_, ct) =>
        {
            int now = Interlocked.Increment(ref live);
            InterlockedMax(ref most, now);
            await Task.Delay(TimeSpan.FromMilliseconds(30), ct);
            Interlocked.Decrement(ref live);
        });

        static string Input(int count) => SetCount(Integer(count));
        string select = SelectBy(
            (0, Selection([("a", Input(1)), ("b", Input(10))], ["a", "b"])),
            (2, Selection([("c", Input(100))], ["b", "c"])),
            (11, Selection([("c", Input(100))], ["a", "c"])),
            (13, Selection([], ["c"])),
            (103, Selection([], ["b"])),
            (112, Selection([], ["a"])));
        string completion = SetCount(Add(Field("count"), "{\"kind\":\"field\",\"input\":\"child\",\"path\":[\"state\",\"count\"]}"));
        string flow = Flow(
            "set-flow",
            "collect",
            $$$$"""
            {"kind":"Subworkflow","key":"collect","routes":[{"kind":"Next","label":"next","target":"finish"}],
             "subworkflow":{"kind":"FirstChild","workflow":{"name":"child-flow","version":1},"maxOutstanding":2,"select":{{{{select}}}},"completion":{{{{completion}}}}}}
            """);
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, SubworkflowFlow(asEntry: true) + "," + flow);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("set-flow", "set", count: 0));
        var finished = await AttachAsync(runtime, "set-flow", "set");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(2 + 11 + 101);
        await Assert.That(Volatile.Read(ref most)).IsLessThanOrEqualTo(2);
        await Assert.That(await CountAsync(db.ConnectionString, ChildLinks, PortableTenant)).IsEqualTo(3L);
        await Assert.That(await CountAsync(db.ConnectionString, ConsumedLinks, PortableTenant)).IsEqualTo(3L);

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("set-flow", "empty", count: 500));
        var empty = await AttachAsync(runtime, "set-flow", "empty");
        await Assert.That(empty.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(empty)).IsEqualTo(500);
        await Assert.That(await CountAsync(db.ConnectionString, ChildLinks, PortableTenant)).IsEqualTo(3L);
        await AssertNothingIsHeldAsync(db.ConnectionString);

        static void InterlockedMax(ref int target, int value)
        {
            for (int seen = Volatile.Read(ref target); value > seen; seen = Volatile.Read(ref target))
            {
                Interlocked.CompareExchange(ref target, value, seen);
            }
        }
    }

    /// <summary>
    /// A child that ends, or the last arm of a fork, settles in one exchange, the lane finish that carries its side record.
    /// The wake of the parent takes two more: the snapshot and the apply.
    /// </summary>
    /// <remarks>
    /// The counter records an exchange when the client has its answer. The attach can read the committed end of the parent
    /// before that, so the test first waits for the record of the second exchange.
    /// The measured host runs without recovery sweeps because an idle queue probe also counts as a lane call.
    /// </remarks>
    [Test]
    [Arguments("fork-flow")]
    [Arguments("leaf-flow")]
    [CountGate("settle-child-or-arm", CountHost.Server)]
    public async Task AChildOrTheLastArmSettlesInOneExchangeAndTheParentWakesInTwoOnTheServer(string workflow)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var worker = await StartCompositionWorkerAsync((context, ct) =>
        {
            if (context.OperationKey is not ("arm1-5" or "child-5"))
            {
                return ValueTask.CompletedTask;
            }

            entered.TrySetResult();
            return new ValueTask(release.Task.WaitAsync(ct));
        });
        await using (await StartRetryHostAsync(
            db.ConnectionString, worker, ForkFlow(2, asEntry: true) + "," + SubworkflowFlow(asEntry: true) + "," + Flow("leaf-flow", "call", Call("call", "child-flow", "finish"))))
        {
        }

        var counter = new ExchangeCounter();
        await using var server = await StartPortableHostAsync(
            db.ConnectionString, counter, configure: static opts => opts.EnableBackgroundRecovery = false);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart(workflow, "warm", count: 1));
        await AttachAsync(runtime, workflow, "warm");
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart(workflow, "measured", count: 5));
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(30));
        if (workflow == "fork-flow")
        {
            await WaitForCountAsync(db.ConnectionString, ArmOutcomes, 3);
        }

        long finishes = PortableLaneCalls(counter);
        long wakes = Wakes();
        long mark = counter.Exchanges;
        release.TrySetResult();
        var finished = await AttachAsync(runtime, workflow, "measured");

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        for (int turn = 0; turn < 200 && Wakes() - wakes < 2; turn++)
        {
            await Task.Delay(10);
        }

        string log = string.Join('\n', counter.Log.Skip((int)mark));
        await Assert.That(PortableLaneCalls(counter) - finishes).IsEqualTo(1L).Because(log);
        await Assert.That(Wakes() - wakes).IsEqualTo(2L).Because(log);

        long Wakes() => counter.Count("read_workflow_snapshots_v1(") + counter.Count("apply_wait_inputs_v1(");
    }

    /// <summary>
    /// A child whose sweep finds each place of the pool taken starts when the places are free again. The pump of the
    /// dispatcher takes the whole window for the time of one claim, so this occurs in an idle pool. The host runs without
    /// recovery sweeps, so no poll starts the child.
    /// </summary>
    [Test]
    public async Task AChildThatFindsNoFreePlaceStartsWhenThePlacesAreFree()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        await using var server = await StartRetryHostAsync(
            db.ConnectionString,
            worker,
            SubworkflowFlow(asEntry: true) + "," + Flow("leaf-flow", "call", Call("call", "child-flow", "finish")),
            static opts => opts.EnableBackgroundRecovery = false);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var dispatcher = server.App.Services.GetRequiredKeyedService<PostgresWorkDispatcher>("default");
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using (await TakeEachPlaceAsync(dispatcher, limit.Token))
        {
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart("leaf-flow", "crowded", count: 5));
            await runtime.DrainDueTimedWaitsAsync(limit.Token);
            while (!runtime.IsTimedSweepQuiescent)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(5), limit.Token);
            }

            await Assert.That(await CountAsync(db.ConnectionString, QueueRows, PortableTenant)).IsEqualTo(1L);
        }

        var finished = await AttachAsync(runtime, "leaf-flow", "crowded", seconds: 10);

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A parent starts more children than its pool has places, and each child goes on from its step to a signal. A child that
    /// parks gives its place back and takes no other child from the queue, so the free place itself must start the next one.
    /// The host runs without recovery sweeps, so no poll starts it.
    /// </summary>
    [Test]
    public async Task TheChildrenThatParkOnASignalGiveTheirPlacesToTheQueuedChildren()
    {
        const int children = 2;
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, ParkedChildrenFlows(children), static opts =>
        {
            opts.DefaultPoolCapacity = 1;
            opts.EnableBackgroundRecovery = false;
        });
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("set-flow", "parked", count: 0));
        await WaitForCountAsync(db.ConnectionString, PendingSignals, children);
        while (await ReadTextAsync(
            db.ConnectionString,
            "SELECT min(scope) FROM bifrost_server.workflow_signal_cursor WHERE tenant = $1 AND status = 'Pending'",
            PortableTenant) is { } scope)
        {
            await runtime.SignalWorkflowAsync(PortableTenant, "parked-flow", 1, scope, new ServerWorkflowSignalRequest
            {
                SignalName = "go",
                DeduplicationId = "go-1",
                Payload = JsonSerializer.SerializeToElement(new { count = 1, tags = Array.Empty<int>() }),
            });
        }

        var finished = await AttachAsync(runtime, "set-flow", "parked", seconds: 10);

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(children);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A child run or fork arm queued while another host holds the pool's only place starts as soon as the peer releases
    /// that place, both with background recovery disabled (isolating the cross-host wake) and enabled (fallback, #728).
    /// </summary>
    /// <param name="workflow">The parent workflow (<c>leaf-flow</c> for a child run or <c>fork-flow</c> for fork arms).</param>
    /// <param name="enableRecovery">Whether background recovery sweeps are enabled on both hosts.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("leaf-flow", false)]
    [Arguments("fork-flow", false)]
    [Arguments("leaf-flow", true)]
    [Arguments("fork-flow", true)]
    public async Task AnotherHostFreeingAPlaceWakesAQueuedChildOrForkArm(string workflow, bool enableRecovery)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var holdEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        long queuedStartedAt = 0;
        await using var worker = await StartCompositionWorkerAsync((context, ct) =>
        {
            if (context.OperationKey == "hold-1")
            {
                holdEntered.TrySetResult();
                return new ValueTask(releaseHold.Task.WaitAsync(ct));
            }

            if (context.OperationKey is "child-5" or "arm0-5" or "arm1-5")
            {
                Interlocked.CompareExchange(ref queuedStartedAt, System.Diagnostics.Stopwatch.GetTimestamp(), 0);
            }

            return ValueTask.CompletedTask;
        });
        string workflows = Flow("hold-flow", "hold", Dispatch("hold", "finish", "finish", Result())) + "," +
            ForkFlow(2, asEntry: true) + "," +
            SubworkflowFlow(asEntry: true) + "," +
            Flow("leaf-flow", "call", Call("call", "child-flow", "finish"));
        Action<BifrostServerOptions> configure = opts =>
        {
            opts.DefaultPoolCapacity = 1;
            opts.EnableBackgroundRecovery = enableRecovery;
        };
        await using var hostA = await StartRetryHostAsync(db.ConnectionString, worker, workflows, configure);
        await using var hostB = await StartPortableHostAsync(db.ConnectionString, counter: null, configure: configure);
        var runtimeA = hostA.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var runtimeB = hostB.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        if (!enableRecovery)
        {
            runtimeA.PlaceRecheckTimeout = TimeSpan.FromMinutes(1);
        }

        await runtimeB.StartWorkflowAsync(PortableTenant, PortableStart("hold-flow", "peer-hold", count: 1));
        await holdEntered.Task.WaitAsync(limit.Token);

        await runtimeA.StartWorkflowAsync(PortableTenant, PortableStart(workflow, "peer-wake", count: 5));
        await runtimeA.DrainDueTimedWaitsAsync(limit.Token);
        while (!runtimeA.IsTimedSweepQuiescent)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(5), limit.Token);
        }

        await Assert.That(await CountAsync(db.ConnectionString, QueueRows, PortableTenant)).IsGreaterThanOrEqualTo(1L);
        long placeEpochBefore = runtimeA.ReadPlaceWakeEpoch();
        long peerWakesBefore = runtimeA.PeerPlaceWakeCount;
        var dropped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (enableRecovery)
        {
            runtimeA.DropPeerWakeProbe = () => dropped.TrySetResult();
        }

        long releasedAt = System.Diagnostics.Stopwatch.GetTimestamp();
        releaseHold.TrySetResult();

        var held = await AttachAsync(runtimeB, "hold-flow", "peer-hold", seconds: 10);
        var finished = await AttachAsync(runtimeA, workflow, "peer-wake", seconds: 10);

        await Assert.That(held.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        long enteredAt = Volatile.Read(ref queuedStartedAt);
        await Assert.That(enteredAt).IsGreaterThanOrEqualTo(releasedAt);
        if (enableRecovery && runtimeA.PeerPlaceWakeCount > peerWakesBefore)
        {
            await dropped.Task.WaitAsync(limit.Token);
        }

        var latency = System.Diagnostics.Stopwatch.GetElapsedTime(releasedAt, enteredAt);
        Console.WriteLine($"workflow={workflow} recovery={enableRecovery} dropped={dropped.Task.IsCompletedSuccessfully} release_to_start_ms={latency.TotalMilliseconds:F1} peer_wakes={runtimeA.PeerPlaceWakeCount - peerWakesBefore}");
        if (!enableRecovery)
        {
            await Assert.That(runtimeA.ReadPlaceWakeEpoch()).IsGreaterThan(placeEpochBefore);
            await Assert.That(runtimeA.PeerPlaceWakeCount).IsGreaterThan(peerWakesBefore);
        }

        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>A parent that starts all its children in one commit, and a child of one dispatch and then one signal wait.</summary>
    private static string ParkedChildrenFlows(int children)
    {
        string[] keys = [.. Enumerable.Range(0, children).Select(static child => string.Create(CultureInfo.InvariantCulture, $"c{child}"))];
        string select = SelectBy(
            [.. keys.Select((key, index) => (index, Selection(index == 0 ? [.. keys.Select(static start => (start, SetCount(Integer(0))))] : [], [key])))]);
        string completion = SetCount(Add(Field("count"), "{\"kind\":\"field\",\"input\":\"child\",\"path\":[\"state\",\"count\"]}"));
        string wait = $$$$"""
            {"kind":"Signal","key":"wait","timeout":"PT3600S","signal":{"signalName":"go","payloadSchema":"{{{{PortableSchema}}}}"},"routes":[
             {"kind":"TimedOut","label":"timed-out","target":"finish","expression":{{{{Field()}}}}},
             {"kind":"Signaled","label":"signaled","target":"finish","expression":{{{{Field()}}}}}]}
            """;
        string collect = $$$$"""
            {"kind":"Subworkflow","key":"collect","routes":[{"kind":"Next","label":"next","target":"finish"}],
             "subworkflow":{"kind":"FirstChild","workflow":{"name":"parked-flow","version":1},"maxOutstanding":{{{{children}}}},"select":{{{{select}}}},"completion":{{{{completion}}}}}}
            """;
        return Flow("parked-flow", "step", Dispatch("step", "wait", "wait", Result()), wait) + "," + Flow("set-flow", "collect", collect);
    }

    /// <summary>Takes the whole window of an idle dispatcher in one reservation, between two claims of its pump.</summary>
    private static async Task<SlotReservation> TakeEachPlaceAsync(PostgresWorkDispatcher dispatcher, CancellationToken cancellationToken)
    {
        while (true)
        {
            var places = dispatcher.ReserveDirectSlots(16);
            if (places.Count == 16)
            {
                return places;
            }

            places.Dispose();
            await Task.Delay(TimeSpan.FromMilliseconds(5), cancellationToken);
        }
    }

    /// <summary>
    /// The WAL that a fork writes for each further arm does not grow with the number of arms: one small row for each arm
    /// settles, and no arm rewrites the states of the others. The cost of an arm between 8 and 32 arms is at most 1.25
    /// times its cost between 2 and 8 arms.
    /// </summary>
    [Test]
    [NotInParallel]
    [CountGate("fork-wal", CountHost.Server)]
    public async Task TheWalOfAForkArmDoesNotGrowWithTheNumberOfArmsOnTheServer()
    {
        int[] sizes = [2, 8, 32];
        await using var db = await PrivateDatabase.CreateAsync(ServerPerformanceDatabase.GetConnectionString());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, string.Join(',', sizes.Select(static arms => Flow(FlowOf(arms), "split", ForkNodes(arms, "finish")))), static opts => opts.DefaultPoolCapacity = 64);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await using var observer = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        foreach (int arms in sizes)
        {
            await RunAsync(arms, "warm");
        }

        var perRun = new Dictionary<int, double>();
        foreach (int arms in sizes)
        {
            string lsn = (string)(await ScalarOfAsync("SELECT pg_current_wal_insert_lsn()::text", null))!;
            for (int round = 0; round < 4; round++)
            {
                await RunAsync(arms, "round-" + round.ToString(CultureInfo.InvariantCulture));
            }

            perRun[arms] = (double)(decimal)(await ScalarOfAsync("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)", lsn))! / 4.0;
        }

        double small = (perRun[8] - perRun[2]) / 6;
        double large = (perRun[32] - perRun[8]) / 24;
        await Assert.That(large / small).IsLessThanOrEqualTo(1.25).Because(
            string.Create(CultureInfo.InvariantCulture, $"wal/run fork2={perRun[2]:F0} fork8={perRun[8]:F0} fork32={perRun[32]:F0}; per arm {small:F0} then {large:F0}"));

        static string FlowOf(int arms) => string.Create(CultureInfo.InvariantCulture, $"fork{arms}-flow");

        async Task RunAsync(int arms, string scope)
        {
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart(FlowOf(arms), scope, count: 1));
            var finished = await AttachAsync(runtime, FlowOf(arms), scope);
            await Assert.That(StateCount(finished)).IsEqualTo(2 * arms);
        }

        async Task<object?> ScalarOfAsync(string sql, string? argument)
        {
            await using var read = observer.CreateCommand(sql);
            if (argument is not null)
            {
                PgParamBuilder.For(read.Parameters).Text(argument);
            }

            return await read.ExecuteScalarAsync();
        }
    }

    /// <summary>
    /// A merge that fails moves the parent to review one time, with the evidence of the failure, and the wake of the
    /// parent does not come again.
    /// </summary>
    [Test]
    public async Task AMergeThatFailsMovesTheParentToReview()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        string missing = "{\"kind\":\"member\",\"operand\":{\"kind\":\"binary\",\"op\":\"index\",\"left\":{\"kind\":\"field\",\"input\":\"arms\",\"path\":[]},\"right\":"
            + Integer(9) + "},\"path\":[\"state\"]}";
        string flow = ForkNodes(2, "finish");
        int merge = flow.IndexOf("\"merge\":", StringComparison.Ordinal);
        flow = string.Concat(flow.AsSpan(0, merge), "\"merge\":", missing, flow.AsSpan(flow.IndexOf(",\"routes\"", merge, StringComparison.Ordinal)));
        await using var server = await StartRetryHostAsync(db.ConnectionString, worker, Flow("fork-flow", "split", flow));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("fork-flow", "broken", count: 5));
        var reviewed = await AttachAsync(runtime, "fork-flow", "broken");

        await Assert.That(reviewed.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(StateCount(reviewed)).IsEqualTo(5);
        await Assert.That(await DecisionFailuresAsync(db.ConnectionString)).Contains("split");
        await Assert.That(await CountAsync(db.ConnectionString, ArmOutcomes, PortableTenant)).IsEqualTo(2L);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>Arms and children start in the pool that the program states for their first job when the server serves it, and the parent still wakes.</summary>
    [Test]
    public async Task ArmsAndChildrenRunInTheServedPoolOfTheirJob()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, ForkFlow(4, asEntry: false) + "," + SubworkflowFlow(asEntry: false), static opts => opts.AddPool("main", 2));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("fork-flow", "pooled", count: 5));
        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("parent-flow", "pooled", count: 5));

        var forked = await AttachAsync(runtime, "fork-flow", "pooled");
        var called = await AttachAsync(runtime, "parent-flow", "pooled");

        await Assert.That(forked.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(forked)).IsEqualTo(28);
        await Assert.That(called.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(StateCount(called)).IsEqualTo(8);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    /// <summary>
    /// A server that stops while an operator-restarted run is in its last step commits the end of that run with the records
    /// that belong to it: the settlement of a child, the outcome of an arm, or the evidence of a decision that failed. A
    /// restarted run holds a carrier lease, and the pool of a server that stops reserves no places. The next server then
    /// has nothing to repair.
    /// </summary>
    [Test]
    [Arguments("child")]
    [Arguments("arm")]
    [Arguments("decision")]
    public async Task ARestartedRunThatEndsWhileTheServerStopsKeepsItsRecords(string kind)
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int entered = 0;
        string held = kind switch { "child" => "child-5", "arm" => "arm1-5", _ => "charge-5" };
        await using var worker = await StartCompositionWorkerAsync((context, ct) =>
        {
            if (context.OperationKey != held)
            {
                return ValueTask.CompletedTask;
            }

            Interlocked.Increment(ref entered);
            return new ValueTask(release.Task.WaitAsync(ct));
        });
        var (workflow, node) = kind switch
        {
            "child" => ("parent-flow", "child"),
            "arm" => ("fork-flow", "arm1"),
            _ => ("missing-flow", "charge"),
        };
        await using (var first = await StartRetryHostAsync(
            db.ConnectionString, worker, string.Join(',', SubworkflowFlow(asEntry: true), ForkFlow(2, asEntry: true), ReviewFlows())))
        {
            var runtime = first.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            await runtime.StartWorkflowAsync(PortableTenant, PortableStart(workflow, "drained", count: 5));
            await WaitForCallsAsync(1);
            string[] target = (await ReadTextAsync(
                db.ConnectionString,
                $"SELECT workflow_name || '|' || scope FROM bifrost_server.workflow_run WHERE tenant = $1 AND current_node = '{node}'",
                PortableTenant))!.Split('|');
            _ = await runtime.RestartWorkflowAsync(PortableTenant, target[0], 1, target[1], new ServerWorkflowRestartRequest { FromNode = node });
            await WaitForCallsAsync(2);

            var stopping = Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(
                first.App,
                ShutdownMode.GracefulBounded,
                TimeSpan.FromSeconds(5));
            await Task.Delay(TimeSpan.FromSeconds(1));
            release.TrySetResult();
            await stopping;
        }

        await using var second = await StartPortableHostAsync(db.ConnectionString, counter: null);
        var finished = await AttachAsync(second.App.Services.GetRequiredService<ServerWorkflowRuntime>(), workflow, "drained");
        if (kind == "decision")
        {
            await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
            await Assert.That(await DecisionFailuresAsync(db.ConnectionString)).Contains("charge");
        }
        else
        {
            await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
            await Assert.That(StateCount(finished)).IsEqualTo(kind == "child" ? 7 : 12);
        }

        await Assert.That(entered).IsEqualTo(2);
        await AssertNothingIsHeldAsync(db.ConnectionString);

        async Task WaitForCallsAsync(int count)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            while (Volatile.Read(ref entered) < count)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(20), timeout.Token);
            }
        }
    }

    /// <summary>
    /// The arms of a fork that is wider than its pool run one after the other, and the end of an arm takes the next arm from
    /// the queue. No arm waits for the idle poll of the queue, which comes only every few seconds.
    /// </summary>
    [Test]
    public async Task AForkWiderThanItsPoolDoesNotWaitForTheIdlePoll()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var worker = await StartCompositionWorkerAsync(static (_, _) => ValueTask.CompletedTask);
        await using var server = await StartRetryHostAsync(
            db.ConnectionString, worker, ForkFlow(10, asEntry: true), static opts => opts.DefaultPoolCapacity = 1);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await runtime.StartWorkflowAsync(PortableTenant, PortableStart("fork-flow", "wide", count: 5));
        var finished = await AttachAsync(runtime, "fork-flow", "wide", seconds: 10);

        await Assert.That(finished.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(await DecisionFailuresAsync(db.ConnectionString));
        await Assert.That(StateCount(finished)).IsEqualTo(60);
        await AssertNothingIsHeldAsync(db.ConnectionString);
    }

    private static string RunsWith(string status) => $"SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND status = '{status}'";

    private static async Task<ServerWorkflowSnapshot> AttachAsync(ServerWorkflowRuntime runtime, string workflow, string scope, int seconds = 30)
    {
        using var attach = new CancellationTokenSource(TimeSpan.FromSeconds(seconds));
        return (await runtime.AttachWorkflowAsync(PortableTenant, workflow, 1, scope, attach.Token))!;
    }

    private static async Task AssertNothingIsHeldAsync(string connectionString)
    {
        await WaitForCountAsync(connectionString, HeldPlaces, 0);
        await WaitForCountAsync(connectionString, QueueRows, 0);
        await Assert.That(await CountAsync(
            connectionString, "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND lease_id IS NOT NULL", PortableTenant)).IsEqualTo(0L);
    }

    /// <summary>
    /// Settles each arm and each child that ended again, as failed, through the function that every end commits with. A
    /// late second end of the same run sends the same call.
    /// </summary>
    private static async Task SettleAgainAsync(string connectionString)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            """
            SELECT count(bifrost_server.kernel_side_records_v1(
                clock_timestamp(), ARRAY[1], ARRAY[r.run_id], ARRAY[1], ARRAY[r.tenant], ARRAY[r.workflow_name], ARRAY[r.workflow_version],
                ARRAY[r.scope], ARRAY[r.generation], ARRAY[r.revision - 1], ARRAY[1], ARRAY[e.kind], ARRAY[e.id], ARRAY[NULL::uuid],
                ARRAY[NULL::uuid], ARRAY[e.arm], ARRAY[NULL::bigint], ARRAY['Failed'], ARRAY[NULL::text], ARRAY[NULL::text],
                ARRAY[NULL::text], ARRAY[NULL::text])::text)
            FROM bifrost_server.workflow_run AS r
            JOIN (SELECT 3::smallint AS kind, a.barrier_id AS id, a.arm_index AS arm, a.run_id FROM bifrost_server.workflow_arm_outcome AS a
                  UNION ALL
                  SELECT 2::smallint, l.call_id, NULL::integer, c.run_id
                  FROM bifrost_server.workflow_child_link AS l
                  JOIN bifrost_server.workflow_run AS c ON c.scope = 'bifrost-child:' || replace(l.call_id::text, '-', '')) AS e
              ON e.run_id = r.run_id
            WHERE r.tenant = $1
            """,
            connection);
        PgParamBuilder.For(command.Parameters).Text(PortableTenant);
        await Assert.That((long)(await command.ExecuteScalarAsync())!).IsEqualTo(2L);
    }

    /// <summary>A worker whose <c>add</c> runs <paramref name="body"/> for each step and then adds one to the count.</summary>
    private static Task<RunningApp> StartCompositionWorkerAsync(Func<HandlerAttemptContext, CancellationToken, ValueTask> body) =>
        StartSdkWorkerAsync("composition-worker", builder => builder
            .AddJobContract(PortableContract())
            .AddRawJobHandler("add", 1, async (context, input, ct) =>
            {
                await body(context, ct);
                return JsonSerializer.SerializeToElement(new { count = input.GetProperty("count").GetInt32() + 1, tags = Array.Empty<int>() });
            }, PortableSchema, PortableSchema));

    /// <summary>The answer of a child selection. It is complete when no child is eligible.</summary>
    private static string Selection((string Key, string Input)[] starts, string[] eligible) =>
        "{\"kind\":\"object\",\"members\":{\"starts\":{\"kind\":\"array\",\"items\":["
        + string.Join(',', starts.Select(static start => "{\"kind\":\"object\",\"members\":{\"key\":" + TextLiteral(start.Key) + ",\"input\":" + start.Input + "}}"))
        + "]},\"eligible\":{\"kind\":\"array\",\"items\":[" + string.Join(',', eligible.Select(TextLiteral))
        + "]},\"complete\":{\"kind\":\"literal\",\"value\":{\"type\":\"boolean\",\"value\":" + (eligible.Length == 0 ? "true" : "false") + "}}}}";

    /// <summary>A child selection by the count of the parent, and a complete one for each other count.</summary>
    private static string SelectBy(params (int Count, string Selection)[] cases)
    {
        string otherwise = Selection([], []);
        foreach (var (count, selection) in cases)
        {
            otherwise = "{\"kind\":\"if\",\"condition\":{\"kind\":\"binary\",\"op\":\"equal\",\"left\":" + Field("count") + ",\"right\":" + Integer(count)
                + "},\"then\":" + selection + ",\"else\":" + otherwise + "}";
        }

        return otherwise;
    }

    private static string TextLiteral(string value) => "{\"kind\":\"literal\",\"value\":{\"type\":\"string\",\"value\":\"" + value + "\"}}";

    private static string Flow(string name, string entry, params string[] nodes) =>
        $$$$"""
        {"key":{"name":"{{{{name}}}}","version":1},"stateSchema":"{{{{PortableSchema}}}}","entry":"{{{{entry}}}}","steps":[
         {{{{string.Join(',', nodes.Append("""{"kind":"End","key":"finish"}"""))}}}}]}
        """;

    /// <summary>A fork of <paramref name="arms"/> dispatches and an end. The fork is the entry, or it comes after one dispatch.</summary>
    private static string ForkFlow(int arms, bool asEntry, string failure = "gather", string? retry = null) =>
        asEntry
            ? Flow("fork-flow", "split", ForkNodes(arms, "finish", failure, retry))
            : Flow("fork-flow", "before", Dispatch("before", "split", "finish", Result()), ForkNodes(arms, "finish", failure, retry));

    /// <summary>
    /// The nodes <c>split</c>, <c>arm0</c> and up, and <c>gather</c>. Each arm is one dispatch, whose failure route goes
    /// to the join or to the end.
    /// </summary>
    private static string ForkNodes(int arms, string next, string failure = "gather", string? retry = null)
    {
        string[] keys = [.. Enumerable.Range(0, arms).Select(static arm => string.Create(CultureInfo.InvariantCulture, $"arm{arm}"))];
        string routes = string.Join(',', keys.Select(static key => $$"""{"kind":"Next","label":"{{key}}","target":"{{key}}"}"""));
        return string.Join(
            ',',
            [
                $$"""{"kind":"Fork","key":"split","routes":[{{routes}}]}""",
                .. keys.Select(key => Dispatch(key, "gather", failure, Result(), retry is null ? null : "\"retry\":" + retry)),
                Join(keys, next),
            ]);
    }

    /// <summary>A join that adds the counts of its arms, and <see cref="FailedArm"/> in place of the count of an arm that did not succeed. The sum is a balanced tree, because an expression can be 32 levels deep.</summary>
    private static string Join(string[] sources, string next)
    {
        var counts = new Queue<string>();
        for (int index = 0; index < sources.Length; index++)
        {
            string arm = "{\"kind\":\"binary\",\"op\":\"index\",\"left\":{\"kind\":\"field\",\"input\":\"arms\",\"path\":[]},\"right\":" + Integer(index) + "}";
            string succeeded = "{\"kind\":\"binary\",\"op\":\"equal\",\"left\":{\"kind\":\"member\",\"operand\":" + arm
                + ",\"path\":[\"outcome\"]},\"right\":{\"kind\":\"literal\",\"value\":{\"type\":\"string\",\"value\":\"Success\"}}}";
            string count = "{\"kind\":\"member\",\"operand\":" + arm + ",\"path\":[\"state\",\"count\"]}";
            counts.Enqueue("{\"kind\":\"if\",\"condition\":" + succeeded + ",\"then\":" + count + ",\"else\":" + Integer(FailedArm) + "}");
        }

        while (counts.Count > 1)
        {
            counts.Enqueue(Add(counts.Dequeue(), counts.Dequeue()));
        }

        return $$"""{"kind":"Join","key":"gather","joinSources":[{{string.Join(',', sources.Select(static source => $"\"{source}\""))}}],"merge":{{SetCount(counts.Dequeue())}},"routes":[{"kind":"Next","label":"next","target":"{{next}}"}]}""";
    }

    private static string Call(string key, string workflow, string next) =>
        $$$$"""
        {"kind":"Subworkflow","key":"{{{{key}}}}","routes":[{"kind":"Next","label":"next","target":"{{{{next}}}}"}],
         "subworkflow":{"kind":"Single","workflow":{"name":"{{{{workflow}}}}","version":1},"input":{{{{Field()}}}},"completion":{"kind":"field","input":"child","path":["state"]}}}
        """;

    /// <summary>A child of one dispatch, and a parent that calls it and then dispatches one more time.</summary>
    private static string SubworkflowFlow(bool asEntry)
    {
        string child = Flow("child-flow", "child", Dispatch("child", "finish", "finish", Result()));
        string call = Call("call", "child-flow", "after");
        string after = Dispatch("after", "finish", "finish", Result());
        return child + "," + (asEntry
            ? Flow("parent-flow", "call", call, after)
            : Flow("parent-flow", "before", Dispatch("before", "call", "finish", Result()), call, after));
    }
}
