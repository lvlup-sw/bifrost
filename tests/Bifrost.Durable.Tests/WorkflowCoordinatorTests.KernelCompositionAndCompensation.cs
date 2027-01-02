// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelCompositionAndCompensation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Wolverine;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task KernelSubworkflowCallDifferentialParityAsync(bool childFails)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        var service = CompileKernelSubworkflowParityService();

        var kernelObs = await ExecuteSubworkflowParityArmAsync(service, useWorkflowKernel: true, childFails, ct);

        await Assert.That(kernelObs.TerminalOutcome).IsEqualTo(childFails ? EdgeKind.Failure : EdgeKind.Success);
        if (!childFails)
        {
            await Assert.That(kernelObs.Completion).IsEqualTo(new WorkflowCompletion<int>.Succeeded(820));
            await Assert.That(kernelObs.Snapshot.State).IsEqualTo(820);
        }

        await Assert.That(kernelObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelObs.AllocatorIntentCount).IsEqualTo(0L);
    }

    [Test]
    public async Task KernelFirstChildMaxOutstandingRefillAndSelectionHistoryParityAsync()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        var service = CompileKernelFirstChildParityService();

        var kernelObs = await ExecuteFirstChildParityArmAsync(service, useWorkflowKernel: true, ct);

        await Assert.That(kernelObs.FinalState).IsEqualTo(2134);
        await Assert.That(kernelObs.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(kernelObs.MaxConcurrentObserved).IsLessThanOrEqualTo(2);
        await Assert.That(kernelObs.FirstSelectionWinnerKey).IsEqualTo("B");
        await Assert.That(kernelObs.SelectionChainLength).IsEqualTo(4);
        await Assert.That(kernelObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelObs.AllocatorIntentCount).IsEqualTo(0L);
    }

    [Test]
    public async Task KernelTwoHostFourArmForkJoinConcurrencyRaceParityAsync()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        var service = CompileKernelFourArmForkJoinService();

        var singleHost = await ExecuteFourArmForkJoinArmAsync(service, useWorkflowKernel: true, twoHosts: false, ct);
        var kernelRaceObs = await ExecuteFourArmForkJoinArmAsync(service, useWorkflowKernel: true, twoHosts: true, ct);

        await Assert.That(kernelRaceObs.Completion).IsEqualTo(singleHost.Completion);
        await Assert.That(kernelRaceObs.FinalState).IsEqualTo(singleHost.FinalState);
        await Assert.That(kernelRaceObs.FinalState).IsEqualTo(11_223_349);
        await Assert.That(kernelRaceObs.PostJoinExecutionCount).IsEqualTo(1);
        await Assert.That(kernelRaceObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelRaceObs.AllocatorIntentCount).IsEqualTo(0L);
    }

    /// <summary>
    /// The fourth step fails, or its deadline passed when the third step succeeds. In the second case the run fails in the
    /// commit of the third step, whose ledger entry commits with the start of the rollback. The undo order is the same.
    /// </summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task KernelReverseCompensationSagaDifferentialParityAsync(bool lastStepExpired)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        var service = CompileKernelSagaCompensationService();

        var kernelObs = await ExecuteReverseCompensationSagaArmAsync(service, useWorkflowKernel: true, lastStepExpired, ct);

        await Assert.That(kernelObs.TerminalOutcome).IsEqualTo(EdgeKind.Failure);
        await Assert.That(kernelObs.UnwindOrders.SequenceEqual([3, 1])).IsTrue();
        await Assert.That(kernelObs.RollbackCompleted).IsTrue();
        await Assert.That(kernelObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelObs.AllocatorIntentCount).IsEqualTo(0L);
    }

    [Test]
    public async Task KernelOperatorRollbackAndTwoHostMidCompensationCrashRecoveryAsync()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var service = CompileKernelSagaCompensationService();

        var operatorObs = await ExecuteOperatorSignalRollbackOnKernelAsync(service, ct);
        await Assert.That(operatorObs.TerminalOutcome).IsEqualTo(EdgeKind.Cancelled);
        await Assert.That(operatorObs.RollbackCompleted).IsTrue();
        await Assert.That(operatorObs.UnwindOrders.SequenceEqual([1])).IsTrue();
        await Assert.That(operatorObs.FinalState).IsEqualTo(4521);
        await Assert.That(operatorObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(operatorObs.AllocatorIntentCount).IsEqualTo(0L);

        var crashObs = await ExecuteTwoHostMidCompensationCrashRecoveryAsync(service, ct);
        await Assert.That(crashObs.TerminalOutcome).IsEqualTo(EdgeKind.Failure);
        await Assert.That(crashObs.RollbackCompleted).IsTrue();
        await Assert.That(crashObs.FinalState).IsEqualTo(65_321);
        await Assert.That(crashObs.UndoStep3Attempts).IsGreaterThanOrEqualTo(2);
        await Assert.That(crashObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(crashObs.AllocatorIntentCount).IsEqualTo(0L);
    }

    /// <summary>
    /// A step fails with no handler while an applied step waits for its undo, and the synchronous compensation function of
    /// that step throws or returns no state. The run goes to <c>ReviewRequired</c> with the evidence of the function, the
    /// failed step runs one time, and each ledger entry stays pending: also the entry of the step that applied just before
    /// the run failed. This holds for the in-process step, for the sink of a carried step, and for its detached form. A
    /// child run that goes to review does not settle its link, so its parent waits.
    /// </summary>
    /// <remarks>
    /// Kill probe: when the exception of the plan leaves the step, nothing commits. The run stays <c>Running</c> under a
    /// lease that ends, and recovery runs the failed step again: the wait stops at that second run and sees <c>Running</c>.
    /// </remarks>
    /// <param name="path">The call site: <c>in-process</c>, <c>carried</c> or <c>detached</c>.</param>
    /// <param name="scenario">
    /// The failure: <c>throws</c>, <c>no-state</c>, <c>late</c> (the second step applies and the deadline of the third step
    /// has passed) or <c>child</c> (the run is the child of a waiting parent).
    /// </param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("in-process", "throws")]
    [Arguments("in-process", "no-state")]
    [Arguments("in-process", "late")]
    [Arguments("in-process", "child")]
    [Arguments("carried", "throws")]
    [Arguments("carried", "late")]
    [Arguments("detached", "throws")]
    public async Task ACompensationFunctionThatFailsAfterAnUnhandledStepFailureMovesTheRunToReviewAsync(string path, string scenario)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string connection = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        string prefix = "kundo" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string pool = "undo-pool-" + prefix;
        int secondStepRuns = 0;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
        using var host = BuildKernelCompositionHost(
            source,
            CompileKernelFailingUndoService(),
            prefix,
            tenant,
            pool,
            useWorkflowKernel: true,
            (binding, args, context) => InvokeFailingUndoBindings(binding, args, context, scenario),
            [
                ("forward-job", (_, input, _, _) =>
                {
                    if (input == 25)
                    {
                        Interlocked.Increment(ref secondStepRuns);
                    }

                    return input == 25 && scenario != "late"
                        ? throw new NonRetryableJobException("step-2-boom")
                        : ValueTask.FromResult(input + 20);
                }),
                ("other-job", static (_, input, _, _) => ValueTask.FromResult(input)),
                ("undo-job", static (_, input, _, _) => ValueTask.FromResult(input)),
            ],
            kernelLeaseDuration: TimeSpan.FromSeconds(2),
            proveAllCompensableVisits: true,
            admissionWindow: path == "in-process" ? null : TimeSpan.FromHours(1));
        try
        {
            await EnsureWorkflowStorageAsync(host.Services, ct);
            await host.StartAsync(ct);
            var kernel = host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            kernel.CarriedOutcomesDetached = path == "detached";
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            string workflow = scenario == "child" ? "failing-undo-parent" : "failing-undo-saga";
            _ = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(
                new WorkflowHandle<int>("kernel-failing-undo", workflow, 1, Schema), 5, "undo-deliv-1", ct);

            const string Facts =
                """
                SELECT concat_ws(' ',
                    wr.status,
                    (SELECT string_agg(f.input_kind || ':' || f.node_key || ':' || f.reason, ',')
                     FROM bifrost_server.workflow_decision_failure AS f WHERE f.run_id = wr.run_id),
                    'ledger=' || (SELECT string_agg(l.node_key || ':' || l.rolled_back::text, ',' ORDER BY l.step_ord)
                                  FROM bifrost_server.workflow_compensation_ledger AS l WHERE l.run_id = wr.run_id),
                    'rollbacks=' || (SELECT count(*) FROM bifrost_server.workflow_rollback AS rb WHERE rb.run_id = wr.run_id),
                    'slots=' || (SELECT count(*) FROM bifrost_server.workflow_slot AS s WHERE s.tenant = $1),
                    'leases=' || (SELECT count(*) FROM bifrost_server.workflow_run AS r WHERE r.tenant = $1 AND r.lease_id IS NOT NULL),
                    'intents=' || (SELECT count(*) FROM bifrost_allocation.intent AS i WHERE i.tenant = $1 AND i.outcome_kind IS NULL),
                    'parent=' || (SELECT p.status || ':' || COALESCE(k.terminal_outcome, 'open')
                                  FROM bifrost_server.workflow_child_link AS k
                                  JOIN bifrost_server.workflow_run AS p ON p.run_id = k.parent_run_id
                                  WHERE p.tenant = $1))
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = $1 AND wr.workflow_name = 'failing-undo-saga'
                """;
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async token => Volatile.Read(ref secondStepRuns) > 1 || await ScalarTextAsync(
                    connection,
                    "SELECT COALESCE(max(status), '') FROM bifrost_server.workflow_run WHERE tenant = $1 AND workflow_name = 'failing-undo-saga'",
                    token,
                    tenant) == "ReviewRequired",
                TimeSpan.FromSeconds(15),
                ct);

            string reason = scenario == "no-state"
                ? "Operation is not valid due to the current state of the object."
                : "undo-step-1-boom";
            string expected = $"ReviewRequired 0:step-2:DecisionFailed: InvalidOperationException: {reason} ledger=step-1:false"
                + (scenario == "late" ? ",step-2:false" : string.Empty)
                + " rollbacks=0 slots=0 leases=0 intents=0"
                + (scenario == "child" ? " parent=Waiting:open" : string.Empty);
            await Assert.That(await ScalarTextAsync(connection, Facts, ct, tenant)).IsEqualTo(expected);
            await kernel.SweepPoolAsync(pool, reclaimExpired: true, ct, checkTimedHorizon: true);
            await Assert.That(await ScalarTextAsync(connection, Facts, ct, tenant)).IsEqualTo(expected).Because("a review is not planned again");
            await Assert.That(Volatile.Read(ref secondStepRuns)).IsEqualTo(1);
            await Assert.That(kernel.CarriedOutcomesSettled).IsEqualTo(path == "in-process" ? 0L : 2L)
                .Because("the sink settles the two outcomes of a carried run only");
            await host.StopAsync(ct);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(connection, prefix, [pool]);
        }
    }

    /// <summary>
    /// A compensation job succeeds, and then its reducer throws or the synchronous compensation of the next entry throws.
    /// The run goes to <c>ReviewRequired</c> with the evidence, and the compensation job runs one time. When the reducer ran,
    /// its state and the mark of its entry commit with the review, so nothing undoes that step again. When the reducer
    /// threw, its entry stays pending and the evidence holds the result of the job.
    /// </summary>
    /// <remarks>
    /// Kill probe: when the exception of the plan leaves the step, nothing commits. The lease of the compensation step ends,
    /// and recovery runs the compensation job that succeeded again: the wait stops at that second run.
    /// </remarks>
    /// <param name="path">The call site: <c>in-process</c>, <c>carried</c> or <c>detached</c>.</param>
    /// <param name="scenario">The function that fails: <c>next-undo</c> or <c>reducer</c>.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("in-process", "next-undo")]
    [Arguments("in-process", "reducer")]
    [Arguments("carried", "next-undo")]
    [Arguments("carried", "reducer")]
    [Arguments("detached", "next-undo")]
    public async Task ACompensationFunctionThatFailsAfterACompensationJobMovesTheRunToReviewAsync(string path, string scenario)
    {
        int undoJobs = 0;
        await using var bench = await FailingUndoBench.StartAsync(
            (binding, args, context) => binding.Id == "kundo.comp.apply" && scenario == "reducer"
                ? throw new InvalidOperationException("undo-reducer-boom")
                : InvokeFailingUndoBindings(binding, args, context, "throws"),
            other: static (_, _, _, _) => throw new NonRetryableJobException("step-3-boom"),
            undo: (_, ordinal, _, _) =>
            {
                Interlocked.Increment(ref undoJobs);
                return ValueTask.FromResult(ordinal);
            },
            admissionWindow: path == "in-process" ? null : TimeSpan.FromHours(1));
        bench.Kernel.CarriedOutcomesDetached = path == "detached";
        var run = await bench.StartAsync("failing-undo-job");

        string expected = scenario == "reducer"
            ? "ReviewRequired state=45 0:step-2:DecisionFailed: InvalidOperationException: undo-reducer-boom:2 ledger=step-1:false,step-2:false"
            : "ReviewRequired state=452 0:step-2:DecisionFailed: InvalidOperationException: undo-step-1-boom:- ledger=step-1:false,step-2:true";
        await bench.AssertReviewAsync(run, expected + " rollbacks=1:false queued=0 slots=0 leases=0 intents=0", () => Volatile.Read(ref undoJobs) > 1);
        await Assert.That(Volatile.Read(ref undoJobs)).IsEqualTo(1);
        var history = bench.Services.GetRequiredService<WorkflowHistoryReader>();
        var document = await history.ReadRunAsync(run, bench.Token);
        await Assert.That(document?.Rollback is { Completed: false }).IsTrue().Because("the rollback stays open and visible");
        await Assert.That(document?.Rollback?.ActiveSequence).IsNull().Because("no compensation job is active");
    }

    /// <summary>
    /// The rollback that a parent begins at its wake fails to plan, because a synchronous compensation throws: after a child
    /// failed, after a fork arm failed, and after the last arm of a fork that an operator rollback waits for. The parent goes
    /// to <c>ReviewRequired</c> with the evidence, the entries stay pending, and no wake stays in the queue.
    /// </summary>
    /// <remarks>
    /// Kill probe: when the exception of the plan leaves the wake, nothing commits. The run-ready row of the parent is served
    /// again after its claim ends, and the compensation function runs again: the wait stops at that second call.
    /// </remarks>
    /// <param name="scenario">The wake: <c>child</c>, <c>fork</c> or <c>quiesce</c>.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("child")]
    [Arguments("fork")]
    [Arguments("quiesce")]
    public async Task ACompensationFunctionThatFailsAtTheWakeOfAParentMovesTheParentToReviewAsync(string scenario)
    {
        int undoCalls = 0;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var bench = await FailingUndoBench.StartAsync(
            (binding, args, context) =>
            {
                if (binding.Id == "kundo.undo1")
                {
                    Interlocked.Increment(ref undoCalls);
                }

                return InvokeFailingUndoBindings(binding, args, context, "throws");
            },
            other: async (_, input, _, token) =>
            {
                if (scenario != "quiesce")
                {
                    throw new NonRetryableJobException("other-boom");
                }

                entered.TrySetResult();
                await release.Task.WaitAsync(token);
                return input;
            },
            undo: static (_, ordinal, _, _) => ValueTask.FromResult(ordinal));
        var run = await bench.StartAsync(scenario == "child" ? "failing-undo-child" : "failing-undo-fork");
        if (scenario == "quiesce")
        {
            await entered.Task.WaitAsync(bench.Token);
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async token => await ScalarTextAsync(
                    bench.Connection, "SELECT count(*)::text FROM bifrost_server.workflow_compensation_ledger WHERE tenant = $1", token, bench.Tenant) == "1",
                TimeSpan.FromSeconds(15),
                bench.Token);
            var rollback = await bench.Services.GetRequiredService<DurableCoordinator>().RollbackWorkflowAsync(
                run,
                new DurableRollbackRequest(
                    Guid.NewGuid(), "operator", new HashSet<string>(StringComparer.Ordinal) { DurableCoordinator.CompensationGrant }, "operator-rollback"),
                bench.Token);
            await Assert.That(rollback.Rollback?.QuiescingForkId).IsNotNull().Because(rollback.Reason ?? "the fork still had a running arm");
            release.SetResult();
        }

        string expected = scenario == "child"
            ? "ReviewRequired state=25 4:call:DecisionFailed: InvalidOperationException: undo-step-1-boom:- ledger=step-1:false rollbacks=-"
            : "ReviewRequired state=5 5:split:DecisionFailed: InvalidOperationException: undo-step-1-boom:- ledger=a-arm:false rollbacks="
                + (scenario == "quiesce" ? "1:false" : "-");
        await bench.AssertReviewAsync(run, expected + " queued=0 slots=0 leases=0 intents=0", () => Volatile.Read(ref undoCalls) > 1);
        await Assert.That(Volatile.Read(ref undoCalls)).IsEqualTo(1);
    }

    /// <summary>
    /// An operator rollback of a finished run holds no pooled connection while its first step commits. A nested checkout
    /// from the same pool can wait forever when the pool is small, so the detector refuses it.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [NotInParallel]
    public async Task AnOperatorRollbackHoldsNoConnectionWhileItsFirstStepCommits()
    {
        await using var bench = await CountBench.StartAsync(evidence: true);
        var run = await bench.StartAsync("comp");
        await bench.WaitForStatusAsync(run.Receipt.Scope, "Succeeded");
        var request = new DurableRollbackRequest(
            Guid.NewGuid(), "operator", new HashSet<string>(StringComparer.Ordinal) { DurableCoordinator.CompensationGrant }, "operator-rollback");

        var rollback = await RollbackUnderPoolDetectionAsync(bench.Coordinator, run.Identity, request, bench.Token);

        await Assert.That(rollback.Accepted).IsTrue().Because(rollback.Reason ?? string.Empty);
        await Assert.That(rollback.Rollback?.RollbackId).IsEqualTo(request.DecisionId);
        await Assert.That(rollback.Rollback?.Actor).IsEqualTo(request.Actor);
    }

    private static async Task<DurableRollbackResult> RollbackUnderPoolDetectionAsync(
        DurableCoordinator coordinator, WorkflowRunIdentity run, DurableRollbackRequest request, CancellationToken cancellationToken)
    {
        using var detection = new PostgresPrimitiveIntegrationTests.PoolDetection();
        return await coordinator.RollbackWorkflowAsync(run, request, cancellationToken);
    }

    [Test]
    public async Task KernelWorkRerunEffectFreeReviewReplacesVisitWithInheritedEffectIdAsync() =>
        await RunReviewedReplacementAsync(receiverProof: false, evict: false);

    /// <summary>Only the reviewed middle step is replaced. An independent HTTP receiver records every attempted key.</summary>
    [Test]
    [Property("Consumer", "277")]
    public async Task ReviewedResetReusesOriginalKey() =>
        await RunReviewedReplacementAsync(receiverProof: true, evict: false);

    /// <summary>Two lost child processes exhaust the persisted budget for this visit. The next host cannot start a third.</summary>
    [Test]
    [Property("Consumer", "111")]
    public async Task EvictionLoopStops() =>
        await RunReviewedReplacementAsync(receiverProof: true, evict: true);

    private static int CountSiblingCalls(ConcurrentQueue<int> executions) =>
        executions.Count(static value => value == 29);

    private static async Task RunReviewedReplacementAsync(bool receiverProof, bool evict)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(90)));
        var ct = timeout.Token;
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        string prefix = "krr" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string poolName = "rerun-pool-" + prefix;
        var service = CompileThreeStepWorkflow();
        var effectPlan = new ToggleEffectFreePlan { AllowEffectFree = false };
        var seenEffects = new ConcurrentQueue<Guid>();
        var seenWork = new ConcurrentQueue<Guid>();
        int step2Calls = 0;
        var executions = new ConcurrentQueue<int>();
        await using var receiver = receiverProof ? await EffectReceiver.StartAsync(ct) : null;
        await using var children = evict ? await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct) : null;
        await using var journal = children is null ? null : BifrostNpgsqlDataSourceDefaults.CreatePooled(children.ConnectionString);
        var partition = journal is null ? null : new RecoveryPartition(journal, "tenant", "visit");
        RecoveryLease? first = null;
        RecoveryLease? last = null;
        if (partition is not null)
        {
            await partition.InstallAsync(ct);
        }

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var host = BuildKernelCompositionHost(
            source,
            service,
            prefix,
            tenant,
            poolName,
            useWorkflowKernel: true,
            InvokeStandardBindings,
            [
                ("execute", async (_, input, attemptCtx, token) =>
                {
                    executions.Enqueue(input);
                    if (input == 15)
                    {
                        int n = Interlocked.Increment(ref step2Calls);
                        seenEffects.Enqueue(attemptCtx.EffectId);
                        seenWork.Enqueue(attemptCtx.WorkId);
                        if (n == 1 && children is not null)
                        {
                            string visit = attemptCtx.WorkId.ToString("N");
                            first = await RecoveryPartitionTests.LoseOwnerAsync(children.ConnectionString, "visit", visit, ct);
                            last = await RecoveryPartitionTests.LoseOwnerAsync(children.ConnectionString, "visit", visit, ct);
                            await using var reopened = BifrostNpgsqlDataSourceDefaults.CreatePooled(children.ConnectionString);
                            var replacement = new RecoveryPartition(reopened, "tenant", "visit");
                            var third = await replacement.WaitForLeaseAsync(visit, TimeSpan.FromSeconds(1), 2, ct);
                            if (third is not null || !await replacement.IsQuarantinedAsync(visit, ct))
                            {
                                return -1;
                            }

                            throw new InvalidOperationException("Deadlocked visit exhausted two attempts");
                        }

                        if (receiver is not null)
                        {
                            await receiver.SendAsync(attemptCtx.EffectId, token, n == 1 ? "reject" : "keyed");
                        }

                        if (n == 1)
                        {
                            throw new InvalidOperationException("transient-unproven-failure");
                        }
                    }

                    return input + 10;
                }),
            ],
            effectPlan: effectPlan,
            enableEffectFreeReruns: true);
        try
        {
            await EnsureWorkflowStorageAsync(host.Services, ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var reruns = scope.ServiceProvider.GetRequiredService<DurableWorkReruns>();
            var handle = new WorkflowHandle<int>("durable-proof", "flow", 1, Schema);

            var started = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 5, "rerun-deliv-1", ct);
            await WaitForKernelRunStatusAsync(source, prefix + "doc", tenant, started.Receipt.Scope, "ReviewRequired", ct);

            var (failedInvId, failedWorkId) = await ReadKernelStagedInvocationAsync(source, prefix + "doc", tenant, started.Receipt.Scope, ct);
            var address = new DispatchAddress(tenant, started.Receipt.Scope, started.Receipt.Generation, failedInvId);
            var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" };
            var decisionId = Guid.NewGuid();
            var rerunReq = new WorkflowWorkRerun(address, failedWorkId, decisionId, 1, "verified-effect-free-rerun");

            var whileBlocked = await reruns.IssueAsync(principal, rerunReq, ct);
            await Assert.That(whileBlocked.Status).IsEqualTo(WorkflowWorkRerunStatus.Ineligible);

            var before = await ReadCheckpointEvidenceAsync(source, tenant, started.Receipt.Scope, int.MaxValue, ct);
            await Assert.That(before.Count).IsGreaterThan(0);
            if (partition is not null)
            {
                var staleOwner = first ?? throw new InvalidOperationException("The first child was not observed.");
                var reviewed = last ?? throw new InvalidOperationException("The replacement did not stop.");
                await Assert.That(reviewed.Generation).IsGreaterThan(staleOwner.Generation);
                await Assert.That(await partition.IsQuarantinedAsync(failedWorkId.ToString("N"), ct)).IsTrue();
                await Assert.That(await partition.AcquireAsync(reviewed.Revision, TimeSpan.FromMinutes(1), 20, ct)).IsNull();
                var sibling = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 9, "other", ct);
                await Assert.That(await sibling.Run.WaitForCompletionAsync(ct)).IsEqualTo(new WorkflowCompletion<int>.Succeeded(39));
                await Assert.That(CountSiblingCalls(executions)).IsEqualTo(1);
                await Assert.That(await partition.ReleaseQuarantineAsync(staleOwner, "operator", "stale", ct)).IsFalse();
                await Assert.That(await partition.ReleaseQuarantineAsync(reviewed, "operator", "verified", ct)).IsTrue();
                await Assert.That(await partition.ReleaseQuarantineAsync(reviewed, "operator", "duplicate", ct)).IsFalse();
                Console.WriteLine($"first_generation={staleOwner.Generation} reviewed_generation={reviewed.Generation} sibling_calls={CountSiblingCalls(executions)}");
            }

            effectPlan.AllowEffectFree = true;
            var unauthorized = await reruns.IssueAsync(new RemoteJobPrincipal { TenantId = tenant, ActorId = "reader" }, rerunReq, ct);
            await Assert.That(unauthorized.Status).IsEqualTo(WorkflowWorkRerunStatus.NotFound);
            var stale = await reruns.IssueAsync(principal, rerunReq with { ExpectedWorkRevision = 2 }, ct);
            await Assert.That(stale.Status).IsEqualTo(WorkflowWorkRerunStatus.Conflict);
            await Assert.That(Volatile.Read(ref step2Calls)).IsEqualTo(1);
            if (receiver is not null)
            {
                await Assert.That(await receiver.CountAsync(ct)).IsEqualTo(0L);
            }

            var issued = await reruns.IssueAsync(principal, rerunReq, ct);
            await Assert.That(issued.Status).IsEqualTo(WorkflowWorkRerunStatus.Issued);
            await Assert.That(issued.Receipt).IsNotNull();
            await Assert.That(issued.Receipt!.Lineage).IsEqualTo(new WorkflowWorkLineage(failedWorkId, failedWorkId));

            var replay = await reruns.IssueAsync(principal, rerunReq, ct);
            await Assert.That(replay.Status).IsEqualTo(WorkflowWorkRerunStatus.Existing);
            await Assert.That(replay.Receipt).IsEqualTo(issued.Receipt);

            var conflict = await reruns.IssueAsync(principal, rerunReq with { DecisionId = Guid.NewGuid() }, ct);
            await Assert.That(conflict.Status).IsEqualTo(WorkflowWorkRerunStatus.Conflict);

            var completion = await started.Run.WaitForCompletionAsync(ct);
            await Assert.That(completion).IsEqualTo(new WorkflowCompletion<int>.Succeeded(35));

            var effectsArray = seenEffects.ToArray();
            await Assert.That(effectsArray.Length).IsEqualTo(2);
            await Assert.That(seenWork.Last()).IsEqualTo(issued.Receipt.Allocation.WorkId);
            await Assert.That(effectsArray[1]).IsEqualTo(effectsArray[0]);

            await Assert.That(seenWork.First()).IsEqualTo(failedWorkId);
            await Assert.That(seenWork.Last()).IsNotEqualTo(failedWorkId);
            await Assert.That(executions.Count(static value => value == 5)).IsEqualTo(1);
            await Assert.That(executions.Count(static value => value == 25)).IsEqualTo(1);
            var after = await ReadCheckpointEvidenceAsync(source, tenant, started.Receipt.Scope, before.Revision, ct);
            await Assert.That(after).IsEqualTo(before);
            if (receiver is not null)
            {
                var writes = await receiver.CountAsync(ct);
                await Assert.That(writes).IsEqualTo(1L);
                await Assert.That(receiver.Requests.Length).IsEqualTo(evict ? 1 : 2);
                await Assert.That(receiver.Requests.Distinct().Single()).IsEqualTo(effectsArray[0]);
                Console.WriteLine($"evicted={evict} original={effectsArray[0]} replay={effectsArray[1]} requests={receiver.Requests.Length} writes={writes} unauthorized={unauthorized.Status} stale={stale.Status} revision={before.Revision} history_before={before.Digest} history_after={after.Digest}");
            }

            int martenDocs = await CountAllMartenDocsInSchemaAsync(source, prefix + "doc", ct);
            long intentRows = await CountTenantAllocatorIntentsAsync(source, tenant, ct);
            await Assert.That(martenDocs).IsEqualTo(0);
            await Assert.That(intentRows).IsEqualTo(0L);

            await host.StopAsync(ct);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private static async Task<(int Revision, long Count, string Digest)> ReadCheckpointEvidenceAsync(
        NpgsqlDataSource source, string tenant, string scope, int revision, CancellationToken ct)
    {
        await using var command = source.CreateCommand("""
            SELECT max(c.revision), count(*), md5(string_agg(c::text, ',' ORDER BY c.revision))
            FROM bifrost_server.workflow_run r JOIN bifrost_server.workflow_checkpoint c USING (run_id)
            WHERE r.tenant = $1 AND r.scope = $2 AND c.revision <= $3
            """);
        PgParamBuilder.For(command.Parameters).Text(tenant).Text(scope).Int(revision);
        await using var reader = await command.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        return (reader.GetInt32(0), reader.GetInt64(1), reader.GetString(2));
    }

    private static async Task<SubworkflowParityObservation> ExecuteSubworkflowParityArmAsync(
        CompiledService service,
        bool useWorkflowKernel,
        bool childFails,
        CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        string prefix = "ksub" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string poolName = "sub-pool-" + prefix;

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var host = BuildKernelCompositionHost(
            source,
            service,
            prefix,
            tenant,
            poolName,
            useWorkflowKernel,
            InvokeSubworkflowParityBindings,
            [
                ("parent-job", static (_, input, _, _) => ValueTask.FromResult(input + 5)),
                ("child-job", (_, input, _, _) =>
                {
                    if (childFails && input >= 200)
                    {
                        throw new NonRetryableJobException("child-step-rejected");
                    }

                    return ValueTask.FromResult(input + 50);
                }),
            ]);
        try
        {
            await EnsureWorkflowStorageAsync(host.Services, ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = new WorkflowHandle<int>("kernel-subworkflow-proof", "parent-flow", 1, Schema);

            var started = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 10, "sub-deliv-1", ct);
            var completion = await started.Run.WaitForCompletionAsync(ct);
            var snapshot = await started.Run.GetSnapshotAsync(ct);
            var (terminalOutcome, _, _, martenDocs, _) =
                await InspectRunStorageAsync(host, source, prefix, tenant, started.Receipt, useWorkflowKernel, ct);
            long intentRows = await CountTenantAllocatorIntentsAsync(source, tenant, ct);

            await host.StopAsync(ct);
            return new SubworkflowParityObservation(completion, snapshot, terminalOutcome, martenDocs, intentRows);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private static async Task<FirstChildParityObservation> ExecuteFirstChildParityArmAsync(
        CompiledService service,
        bool useWorkflowKernel,
        CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        string prefix = "kfc" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string poolName = "fc-pool-" + prefix;

        var reachedA = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var reachedB = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var reachedC = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var reachedD = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseA = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseB = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseC = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseD = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        int activeChildren = 0;
        int maxActive = 0;

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var host = BuildKernelCompositionHost(
            source,
            service,
            prefix,
            tenant,
            poolName,
            useWorkflowKernel,
            InvokeFirstChildParityBindings,
            [
                ("child-exec", async (_, input, _, token) =>
                {
                    int cur = Interlocked.Increment(ref activeChildren);
                    UpdateMax(ref maxActive, cur);
                    try
                    {
                        if (input == 1)
                        {
                            reachedA.TrySetResult(true);
                            await releaseA.Task.WaitAsync(token);
                        }
                        else if (input == 2)
                        {
                            reachedB.TrySetResult(true);
                            await releaseB.Task.WaitAsync(token);
                        }
                        else if (input == 3)
                        {
                            reachedC.TrySetResult(true);
                            await releaseC.Task.WaitAsync(token);
                        }
                        else if (input == 4)
                        {
                            reachedD.TrySetResult(true);
                            await releaseD.Task.WaitAsync(token);
                        }

                        return input;
                    }
                    finally
                    {
                        Interlocked.Decrement(ref activeChildren);
                    }
                }),
            ]);
        try
        {
            await EnsureWorkflowStorageAsync(host.Services, ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var documents = host.Services.GetRequiredService<VisitAndResultStore>();
            var history = new WorkflowHistoryReader(documents);
            var handle = new WorkflowHandle<int>("kernel-firstchild-proof", "parent-set", 1, Schema);

            var started = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 0, "fc-deliv-1", ct);
            await Task.WhenAll(reachedA.Task.WaitAsync(ct), reachedB.Task.WaitAsync(ct));

            var parentIdentity = new WorkflowRunIdentity(
                tenant,
                started.Receipt.Scope,
                started.Receipt.Generation,
                new VersionedKey("parent-set", 1),
                started.Receipt.GraphDigest)
            {
                ActivationId = started.Receipt.ActivationId,
            };

            var initialSelection = await WaitForActiveChildSelectionAsync(history, parentIdentity, ct);
            Guid firstWaitId = initialSelection.Id;

            releaseB.TrySetResult(true);
            await reachedC.Task.WaitAsync(ct);
            releaseA.TrySetResult(true);
            await reachedD.Task.WaitAsync(ct);
            releaseC.TrySetResult(true);
            await WaitForSelectionChainWinnersAsync(history, parentIdentity, firstWaitId, 3, ct);
            releaseD.TrySetResult(true);

            var completion = await started.Run.WaitForCompletionAsync(ct);
            await Assert.That(completion).IsEqualTo(new WorkflowCompletion<int>.Succeeded(2134));

            int chainLen = 0;
            string? firstWinnerKey = null;
            Guid? cursorWalk = firstWaitId;
            while (cursorWalk is { } waitId)
            {
                var sel = await history.ReadChildSelectionAsync(parentIdentity, waitId, ct);
                if (sel is null)
                {
                    break;
                }

                chainLen++;
                ProcessChildren(chainLen, sel, ref firstWinnerKey);

                cursorWalk = sel.Successor;
            }

            var (terminalOutcome, _, _, martenDocs, _) =
                await InspectRunStorageAsync(host, source, prefix, tenant, started.Receipt, useWorkflowKernel, ct);
            long intentRows = await CountTenantAllocatorIntentsAsync(source, tenant, ct);

            await host.StopAsync(ct);
            return new FirstChildParityObservation(
                2134,
                terminalOutcome,
                maxActive,
                firstWinnerKey,
                chainLen,
                martenDocs,
                intentRows);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }

        static void ProcessChildren(int chainLen, WorkflowChildSelection sel, ref string? firstWinnerKey)
        {
            if (chainLen == 1 && sel.Winner is { } winId)
            {
                firstWinnerKey = sel.Children.FirstOrDefault(c => c.CallId == winId)?.Key;
            }
        }
    }

    private static async Task<ForkJoinRaceObservation> ExecuteFourArmForkJoinArmAsync(
        CompiledService service,
        bool useWorkflowKernel,
        bool twoHosts,
        CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        string prefix = "kfk" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string poolName = "fork-pool-" + prefix;

        var releases = twoHosts && RuntimeObservations.Directory is not null
            ? Enumerable.Range(0, 4).Select(_ => new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously)).ToArray()
            : null;
        int armsEntered = 0;
        var allArmsReady = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseAllArms = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        int postJoinCalls = 0;

        var owners = new ConcurrentDictionary<Guid, string>();

        Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> ArmWorker(string owner) => async (_, input, context, token) =>
        {
            owners[context.InvocationId] = owner;
            if (Interlocked.Increment(ref armsEntered) == 4)
            {
                allArmsReady.TrySetResult(true);
            }

            await (releases is null ? releaseAllArms : releases[(input / 11) - 1]).Task.WaitAsync(token);
            return input * 10 + (input % 10);
        };
        Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> postJoinWorker = (_, input, _, _) =>
        {
            Interlocked.Increment(ref postJoinCalls);
            return ValueTask.FromResult(input + 5);
        };

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var hostA = BuildKernelCompositionHost(
            source,
            service,
            prefix,
            tenant,
            poolName,
            useWorkflowKernel,
            InvokeFourArmForkBindings,
            [("arm-job", ArmWorker("A")), ("post-join-job", postJoinWorker)],
            maxInFlight: 8, hostLimit: twoHosts ? 2 : 8);
        using var hostB = twoHosts
            ? BuildKernelCompositionHost(
                source,
                service,
                prefix,
                tenant,
                poolName,
                useWorkflowKernel,
                InvokeFourArmForkBindings,
                [("arm-job", ArmWorker("B")), ("post-join-job", postJoinWorker)],
                maxInFlight: 8, hostLimit: twoHosts ? 2 : 8)
            : null;
        try
        {
            await EnsureWorkflowStorageAsync(hostA.Services, ct);
            await hostA.StartAsync(ct);
            if (hostB is not null)
            {
                await hostB.StartAsync(ct);
            }

            await using var scope = hostA.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = new WorkflowHandle<int>("kernel-forkjoin-proof", "four-arm-flow", 1, Schema);

            var started = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 0, "fork-deliv-1", ct);
            await allArmsReady.Task.WaitAsync(ct);
            if (releases is null)
            {
                releaseAllArms.TrySetResult(true);
            }
            else
            {
                await RuntimeObservations.CaptureBarrierAsync(source, tenant, releases, ct);
            }

            await Assert.That(owners.Count).IsEqualTo(4);
            await Assert.That(owners.Values.Distinct().Count()).IsEqualTo(twoHosts ? 2 : 1);

            var completion = await started.Run.WaitForCompletionAsync(ct);
            var snapshot = await started.Run.GetSnapshotAsync(ct);
            int martenDocs = useWorkflowKernel ? await CountAllMartenDocsInSchemaAsync(source, prefix + "doc", ct) : 1;
            long intentRows = await CountTenantAllocatorIntentsAsync(source, tenant, ct);

            if (hostB is not null)
            {
                await hostB.StopAsync(ct);
            }

            await hostA.StopAsync(ct);
            return new ForkJoinRaceObservation(completion, snapshot.State, postJoinCalls, martenDocs, intentRows);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private static async Task<SagaCompensationObservation> ExecuteReverseCompensationSagaArmAsync(
        CompiledService service,
        bool useWorkflowKernel,
        bool lastStepExpired,
        CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        string prefix = "kcmp" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string poolName = "comp-pool-" + prefix;
        var unwindOrders = new ConcurrentQueue<int>();

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var host = BuildKernelCompositionHost(
            source,
            service,
            prefix,
            tenant,
            poolName,
            useWorkflowKernel,
            (binding, args, context) => lastStepExpired && binding.Id == "ksaga.dl" && args[0].GetInt32() >= 60
                ? JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(-5))
                : InvokeSagaCompensationBindings(binding, args, context),
            [
                ("forward-job", static (_, input, _, _) =>
                {
                    if (input >= 60)
                    {
                        throw new NonRetryableJobException("step-4-boom");
                    }

                    return ValueTask.FromResult(input + 20);
                }),
                ("undo-job", (_, seqOrd, _, _) =>
                {
                    unwindOrders.Enqueue(seqOrd);
                    return ValueTask.FromResult(seqOrd);
                }),
            ],
            proveAllCompensableVisits: true);
        try
        {
            await EnsureWorkflowStorageAsync(host.Services, ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var coordinator = host.Services.GetRequiredService<DurableCoordinator>();
            var handle = new WorkflowHandle<int>("kernel-saga-proof", "auto-fail-saga", 1, Schema);

            var started = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 5, "saga-deliv-1", ct);
            _ = await started.Run.WaitForCompletionAsync(ct);
            var snapshot = await started.Run.GetSnapshotAsync(ct);

            var (terminalOutcome, _, _, martenDocs, _) =
                await InspectRunStorageAsync(host, source, prefix, tenant, started.Receipt, useWorkflowKernel, ct);
            bool rollbackDone = await ReadRollbackCompletedFlagAsync(host, source, prefix + "doc", tenant, started.Receipt, useWorkflowKernel, ct);
            long intentRows = await CountTenantAllocatorIntentsAsync(source, tenant, ct);
            string? evidence = await RollbackEvidence.ReadAsync(source, tenant, started.Receipt.Scope);

            await host.StopAsync(ct);
            await Assert.That(evidence).IsEqualTo(lastStepExpired
                ? RollbackEvidence.OfThreeAppliedSteps.Replace("checkpoints 1 2 3 4 3 1 -", "checkpoints 1 2 3 3 1 -", StringComparison.Ordinal)
                : RollbackEvidence.OfThreeAppliedSteps);
            return new SagaCompensationObservation(
                terminalOutcome,
                snapshot.State,
                [.. unwindOrders],
                rollbackDone,
                1,
                martenDocs,
                intentRows);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private static async Task<SagaCompensationObservation> ExecuteOperatorSignalRollbackOnKernelAsync(
        CompiledService service,
        CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        string prefix = "kopr" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string poolName = "opr-pool-" + prefix;
        var unwindOrders = new ConcurrentQueue<int>();

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var host = BuildKernelCompositionHost(
            source,
            service,
            prefix,
            tenant,
            poolName,
            useWorkflowKernel: true,
            InvokeSagaCompensationBindings,
            [
                ("forward-job", static (_, input, _, _) => ValueTask.FromResult(input + 20)),
                ("undo-job", (_, seqOrd, _, _) =>
                {
                    unwindOrders.Enqueue(seqOrd);
                    return ValueTask.FromResult(seqOrd);
                }),
            ],
            proveAllCompensableVisits: true);
        try
        {
            await EnsureWorkflowStorageAsync(host.Services, ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var inspection = scope.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>();
            var coordinator = scope.ServiceProvider.GetRequiredService<DurableCoordinator>();
            var handle = new WorkflowHandle<int>("kernel-saga-proof", "signal-parked-saga", 1, Schema);

            var started = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 5, "opr-deliv-1", ct);
            await WaitForRunWaitingNodeAsync(inspection, tenant, "signal-parked-saga", started.Receipt.Scope, "hold-signal", ct);

            var runIdentity = new WorkflowRunIdentity(
                tenant,
                started.Receipt.Scope,
                started.Receipt.Generation,
                new VersionedKey("signal-parked-saga", 1),
                started.Receipt.GraphDigest)
            {
                ActivationId = started.Receipt.ActivationId,
            };

            var rbReq = new DurableRollbackRequest(
                Guid.NewGuid(),
                "operator-user",
                new HashSet<string>(StringComparer.Ordinal) { DurableCoordinator.CompensationGrant },
                "operator-requested-rollback");
            var rbRes = await coordinator.RollbackWorkflowAsync(runIdentity, rbReq, ct);
            await Assert.That(rbRes.Accepted).IsTrue();

            var rbReplay = await coordinator.RollbackWorkflowAsync(runIdentity, rbReq, ct);
            await Assert.That(rbReplay.Accepted).IsFalse();
            await Assert.That(rbReplay.Rollback?.RollbackId).IsEqualTo(rbReq.DecisionId);

            _ = await started.Run.WaitForCompletionAsync(ct);
            var snapshot = await started.Run.GetSnapshotAsync(ct);
            var (terminalOutcome, _, _, martenDocs, _) =
                await InspectRunStorageAsync(host, source, prefix, tenant, started.Receipt, useWorkflowKernel: true, ct);
            bool rollbackDone = await ReadRollbackCompletedFlagAsync(host, source, prefix + "doc", tenant, started.Receipt, useWorkflowKernel: true, ct);
            long intentRows = await CountTenantAllocatorIntentsAsync(source, tenant, ct);

            await host.StopAsync(ct);
            return new SagaCompensationObservation(
                terminalOutcome,
                snapshot.State,
                [.. unwindOrders],
                rollbackDone,
                1,
                martenDocs,
                intentRows);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private static async Task<SagaCompensationObservation> ExecuteTwoHostMidCompensationCrashRecoveryAsync(
        CompiledService service,
        CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        string prefix = "kcrsh" + Guid.NewGuid().ToString("N")[..11];
        string tenant = "tenant-" + prefix;
        string poolName = "crash-pool-" + prefix;

        var hostAUndo3Entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var blockHostAUndo3 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var unwindOrders = new ConcurrentQueue<int>();
        int undo3Attempts = 0;

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var hostA = BuildKernelCompositionHost(
            source,
            service,
            prefix,
            tenant,
            poolName,
            useWorkflowKernel: true,
            InvokeSagaCompensationBindings,
            [
                ("forward-job", static (_, input, _, _) =>
                {
                    if (input >= 60)
                    {
                        throw new NonRetryableJobException("step-4-boom");
                    }

                    return ValueTask.FromResult(input + 20);
                }),
                ("undo-job", async (_, seqOrd, _, token) =>
                {
                    if (seqOrd == 3)
                    {
                        Interlocked.Increment(ref undo3Attempts);
                        hostAUndo3Entered.TrySetResult(true);
                        await blockHostAUndo3.Task.WaitAsync(token);
                    }

                    unwindOrders.Enqueue(seqOrd);
                    return seqOrd;
                }),
            ],
            kernelLeaseDuration: TimeSpan.FromMilliseconds(220),
            proveAllCompensableVisits: true);
        using var hostB = BuildKernelCompositionHost(
            source,
            service,
            prefix,
            tenant,
            poolName,
            useWorkflowKernel: true,
            InvokeSagaCompensationBindings,
            [
                ("forward-job", static (_, input, _, _) => ValueTask.FromResult(input + 20)),
                ("undo-job", (_, seqOrd, _, _) =>
                {
                    if (seqOrd == 3)
                    {
                        Interlocked.Increment(ref undo3Attempts);
                    }

                    unwindOrders.Enqueue(seqOrd);
                    return ValueTask.FromResult(seqOrd);
                }),
            ],
            kernelLeaseDuration: TimeSpan.FromSeconds(5),
            proveAllCompensableVisits: true);
        try
        {
            await EnsureWorkflowStorageAsync(hostA.Services, ct);
            await hostA.StartAsync(ct);

            WorkflowStartReceipt receipt;
            WorkflowRunId runId;
            await using (var scopeA = hostA.Services.CreateAsyncScope())
            {
                var runsA = scopeA.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                var handle = new WorkflowHandle<int>("kernel-saga-proof", "auto-fail-saga", 1, Schema);
                var started = (WorkflowStartResult<int>.Accepted)await runsA.StartAsync(handle, 5, "crash-deliv-1", ct);
                receipt = started.Receipt;
                runId = started.Run.Id;
            }

            await hostAUndo3Entered.Task.WaitAsync(ct);
            await hostA.StopAsync(ct);

            await hostB.StartAsync(ct);
            await WaitForKernelRunStatusAsync(source, prefix + "doc", tenant, receipt.Scope, "Failed", ct);

            await using var scopeB = hostB.Services.CreateAsyncScope();
            var runsB = scopeB.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handleB = new WorkflowHandle<int>("kernel-saga-proof", "auto-fail-saga", 1, Schema);
            var attached = await runsB.GetRunAsync(handleB, runId, ct);
            await Assert.That(attached).IsNotNull();
            var snapshot = await attached!.GetSnapshotAsync(ct);

            var (terminalOutcome, _, _, martenDocs, _) =
                await InspectRunStorageAsync(hostB, source, prefix, tenant, receipt, useWorkflowKernel: true, ct);
            bool rollbackDone = await ReadRollbackCompletedFlagAsync(hostB, source, prefix + "doc", tenant, receipt, useWorkflowKernel: true, ct);
            long intentRows = await CountTenantAllocatorIntentsAsync(source, tenant, ct);

            await hostB.StopAsync(ct);
            return new SagaCompensationObservation(
                terminalOutcome,
                snapshot.State,
                [.. unwindOrders],
                rollbackDone,
                undo3Attempts,
                martenDocs,
                intentRows);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private static IHost BuildKernelCompositionHost(
        NpgsqlDataSource source,
        CompiledService service,
        string prefix,
        string tenant,
        string poolName,
        bool useWorkflowKernel,
        Func<BindingReference, ImmutableArray<JsonElement>, WorkflowActivationContext, JsonElement> customBindings,
        IReadOnlyList<(string JobName, Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> Handler)> jobHandlers,
        int maxInFlight = 8,
        TimeSpan? kernelLeaseDuration = null,
        IWorkerEffectPlan? effectPlan = null,
        bool enableEffectFreeReruns = false,
        bool proveAllCompensableVisits = false,
        int? hostLimit = null,
        IDurableCompensationEvidence? evidence = null,
        bool history = true,
        Func<string, (string Pool, int Capacity)?>? jobPool = null,
        TimeSpan? admissionWindow = null,
        TimeSpan? pollInterval = null,
        TimeProvider? clock = null,
        Action<IServiceCollection>? services = null,
        Action<IServiceCollection>? lateServices = null,
        Action<WolverineOptions>? configure = null)
    {
        var serializers = JsonSerializerOptions.Web;
        var bindings = new FixtureBindings(service.Coordinator, customInvoke: customBindings);
        var deployment = new WorkflowDeployment
        {
            Bindings = bindings,
            Workers =
            [
                .. service.Worker.Jobs.Select(job => new ActivatedJobExecutable(
                    job.Key,
                    job.Handler.Id,
                    Digest("worker"),
                    Digest("handler"),
                    Digest("input"),
                    Digest(Schema))),
            ],
            Settings = JsonSerializer.SerializeToElement(new { }),
            Capabilities = service.Coordinator.Header.RequiredCapabilities,
        };
        if (service.Coordinator.Workflows.Any(wf => wf.Nodes.Any(n => n.Signal?.SignalName == "saga.resume")))
        {
            deployment = deployment.AddSignal(new WorkflowSignal<int>("saga.resume", new(Schema, 1)));
        }

        var routes = new DurableDispatchRoutes(
            [service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(
                service.Digest,
                job.Key,
                jobPool?.Invoke(job.Key.Name)?.Pool ?? poolName,
                new()
                {
                    Pool = jobPool?.Invoke(job.Key.Name)?.Capacity ?? maxInFlight,
                    PerTenant = jobPool?.Invoke(job.Key.Name)?.Capacity ?? maxInFlight,
                    MaximumAdmissionWindow = admissionWindow,
                })
            {
                Pending = new() { Pool = 64, PerTenant = 64 },
            })]);

        return Host.CreateDefaultBuilder()
            .ConfigureLogging(logging => logging.ClearProviders())
            .UseWolverine(options =>
            {
                var schemas = configure is null
                    ? AcquirePooledWolverineSchemas(options.Services, source, prefix)
                    : new DurableWorkflowSchemas
                    {
                        Documents = prefix + "doc",
                        Messages = prefix + "msg",
                        Queues = prefix + "queue",
                    };
                services?.Invoke(options.Services);
                configure?.Invoke(options);
                options.Services.AddSingleton<IDurableWorkflowStartPolicy, KernelTestAllowAllStartPolicy>();
                options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
                options.Services.AddSingleton<IDurableResultReader>(bindings);
                if (clock is not null)
                {
                    options.Services.AddSingleton(clock);
                }

                options.Services.AddSingleton<IRemoteWorkflowVisitAccess>(new RemoteVisitAccess());
                options.Services.AddBifrostDurableRemoteJobAdmission();
                if (history)
                {
                    options.Services.AddWorkflowHistory();
                }

                if (evidence is not null)
                {
                    options.Services.AddSingleton(evidence);
                }
                else if (proveAllCompensableVisits)
                {
                    options.Services.AddSingleton<IDurableCompensationEvidence>(new AlwaysAppliedCompensationEvidence());
                }

                options.Services.AddSingleton<IWorkerEffectPlan>(effectPlan ?? new FixtureRerunEffectPlan());
                options.Services.AddBifrostJournalWorkerEffectReconciliation();
                options.Services.AddBifrostEffectReview<FixtureEffectReviewAccess>();
                options.Services.AddBifrostWorkflowEffects(
                    [new(tenant, EffectDestination, TimeSpan.FromMinutes(10), new FixtureEffectVerifier())]);

                if (enableEffectFreeReruns)
                {
                    options.Services.AddBifrostEffectFreeWorkReruns<AuthorWorkRerunAccess>();
                }

                var supLimits = kernelLeaseDuration is { } leaseDur
                    ? NewSupervisorLimits() with { HeartbeatLease = leaseDur }
                    : NewSupervisorLimits();

                var builder = options.Services.AddBifrost(service, serializers)
                    .UsePostgres(options, source, schemas)
                    .AddAllRoles<RunGrants>(
                        deployment,
                        routes,
                        supLimits,
                        new() { Interval = pollInterval ?? TimeSpan.FromMilliseconds(20), MaxOwned = hostLimit ?? maxInFlight, ScanBatch = Math.Max(16, hostLimit ?? maxInFlight) });

                foreach (var (jobName, handler) in jobHandlers)
                {
                    var jobHandle = new JobHandle<int, int>(
                        new(service.Worker.Header.ServiceKey, jobName, 1),
                        Schema,
                        Schema);
                    builder.Bind(jobHandle, handler);
                }

                lateServices?.Invoke(options.Services);
            })
            .Build();
    }

    private static int KCompIdentity(int s) => s;

    private static int KCompMul10(int s) => s * 10;

    private static DateTimeOffset KCompMaxDeadline(int _) => DateTimeOffset.MaxValue;

    private static int KCompReplace(int _, int r) => r;

    private static int KCompChildIn(int s) => s + 10;

    private static int KCompChildOut(int parentState, int childState) => parentState + childState;

    private static int KCompReq11(int _) => 11;

    private static int KCompReq22(int _) => 22;

    private static int KCompReq33(int _) => 33;

    private static int KCompReq44(int _) => 44;

    private static int KCompSagaReq(int _, CompensationContext ctx) => (int)ctx.Sequence;

    private static int KCompSagaApply(int s, int ord) => (s * 10) + ord;

    private static DateTimeOffset KCompSagaDeadline(int _, CompensationContext __) => DateTimeOffset.MaxValue;

    private static int KCompSagaSync2(int s, CompensationContext _) => (s * 10) + 2;

    private static int KCompSagaSig(int s, int p) => s + p;

    private static CompiledService CompileKernelSubworkflowParityService()
    {
        var definition = Service.Create("kernel-subworkflow-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var parentJob = definition.Job("parent-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("ksub.parent.handler");
        var childJob = definition.Job("child-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("ksub.child.handler");

        var child = definition.Workflow("child-flow", 1, number)
            .Dispatch(
                "child-step-1",
                childJob,
                d => d.Request("ksub.id", KCompIdentity)
                    .Deadline("ksub.dl", KCompMaxDeadline)
                    .OnSuccess("ksub.rep", KCompReplace, "child-step-2"))
            .Dispatch(
                "child-step-2",
                childJob,
                d => d.Request("ksub.mul10", KCompMul10)
                    .Deadline("ksub.dl", KCompMaxDeadline)
                    .OnSuccess("ksub.rep", KCompReplace, "child-done"))
            .End("child-done");

        definition.Workflow("parent-flow", 1, number)
            .Dispatch(
                "parent-prep",
                parentJob,
                d => d.Request("ksub.id", KCompIdentity)
                    .Deadline("ksub.dl", KCompMaxDeadline)
                    .OnSuccess("ksub.rep", KCompReplace, "call-child"))
            .Subworkflow(
                "call-child",
                child,
                "ksub.child.in",
                KCompChildIn,
                "ksub.child.out",
                KCompChildOut,
                next: "parent-finish")
            .Dispatch(
                "parent-finish",
                parentJob,
                d => d.Request("ksub.id", KCompIdentity)
                    .Deadline("ksub.dl", KCompMaxDeadline)
                    .OnSuccess("ksub.rep", KCompReplace, "done"))
            .End("done");

        var compiled = ServiceCompiler.Compile(definition.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));
    }

    private static JsonElement InvokeSubworkflowParityBindings(
        BindingReference binding,
        ImmutableArray<JsonElement> args,
        WorkflowActivationContext context) =>
        binding.Id switch
        {
            "ksub.id" => args[0],
            "ksub.mul10" => Json(args[0].GetInt32() * 10),
            "ksub.dl" => JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(5)),
            "ksub.rep" => args[1],
            "ksub.child.in" => Json(args[0].GetInt32() + 10),
            "ksub.child.out" => Json(args[0].GetInt32() + args[1].GetInt32()),
            _ => throw new InvalidOperationException(binding.Id),
        };

    private static CompiledService CompileKernelFirstChildParityService()
    {
        var definition = Service.Create("kernel-firstchild-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var childJob = definition.Job("child-exec", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("kfc.child.handler");

        var child = definition.Workflow("item-task", 1, number)
            .Dispatch(
                "run-item",
                childJob,
                d => d.Request("kfc.id", KCompIdentity)
                    .Deadline("kfc.dl", KCompMaxDeadline)
                    .OnSuccess("kfc.rep", KCompReplace, "item-done"))
            .End("item-done");

        definition.Workflow("parent-set", 1, number)
            .AwaitFirstChild("collect-items", child, 2, "kfc.select", SelectFourItems, "kfc.fold", FoldFourItems, "all-done")
            .End("all-done");

        var compiled = ServiceCompiler.Compile(definition.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));
    }

    private static ChildSelection<int> SelectFourItems(int history) => history switch
    {
        0 => new([new("A", 1), new("B", 2)], ["A", "B"]),
        2 => new([new("C", 3)], ["A", "C"]),
        23 => new([new("D", 4)], ["A", "D"]),
        21 => new([new("D", 4)], ["C", "D"]),
        213 => new([], ["D"]),
        231 => new([], ["D"]),
        234 => new([], ["A"]),
        214 => new([], ["C"]),
        _ => new([], [], true),
    };

    private static int FoldFourItems(int acc, ChildCompletion<int> completion) =>
        (acc * 10) + completion.State;

    private static JsonElement InvokeFirstChildParityBindings(
        BindingReference binding,
        ImmutableArray<JsonElement> args,
        WorkflowActivationContext context) =>
        binding.Id switch
        {
            "kfc.id" => args[0],
            "kfc.dl" => JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(5)),
            "kfc.rep" => args[1],
            "kfc.select" => JsonSerializer.SerializeToElement(SelectFourItems(args[0].GetInt32())),
            "kfc.fold" => Json(FoldFourItems(args[0].GetInt32(), args[1].Deserialize<ChildCompletion<int>>() ?? throw new InvalidOperationException("Expected non-null value."))),
            _ => throw new InvalidOperationException(binding.Id),
        };

    private static CompiledService CompileKernelFourArmForkJoinService()
    {
        var definition = Service.Create("kernel-forkjoin-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var armJob = definition.Job("arm-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("kfk.arm.handler");
        var postJob = definition.Job("post-join-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("kfk.post.handler");

        definition.Workflow("four-arm-flow", 1, number)
            .Fork("split-four", "arm-1", "arm-2", "arm-3", "arm-4")
            .Dispatch(
                "arm-1",
                armJob,
                d => d.Request("kfk.req1", KCompReq11).Deadline("kfk.dl", KCompMaxDeadline).OnSuccess("kfk.rep", KCompReplace, "join-four"))
            .Dispatch(
                "arm-2",
                armJob,
                d => d.Request("kfk.req2", KCompReq22).Deadline("kfk.dl", KCompMaxDeadline).OnSuccess("kfk.rep", KCompReplace, "join-four"))
            .Dispatch(
                "arm-3",
                armJob,
                d => d.Request("kfk.req3", KCompReq33).Deadline("kfk.dl", KCompMaxDeadline).OnSuccess("kfk.rep", KCompReplace, "join-four"))
            .Dispatch(
                "arm-4",
                armJob,
                d => d.Request("kfk.req4", KCompReq44).Deadline("kfk.dl", KCompMaxDeadline).OnSuccess("kfk.rep", KCompReplace, "join-four"))
            .JoinAll("join-four", "post-join", "kfk.merge", MergeFourArms, "arm-1", "arm-2", "arm-3", "arm-4")
            .Dispatch(
                "post-join",
                postJob,
                d => d.Request("kfk.id", KCompIdentity).Deadline("kfk.dl", KCompMaxDeadline).OnSuccess("kfk.rep", KCompReplace, "done"))
            .End("done");

        var compiled = ServiceCompiler.Compile(definition.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));
    }

    private static int MergeFourArms(int seed, ImmutableArray<JoinedWorkflowArm<int>> arms)
    {
        int acc = seed;
        foreach (var arm in arms)
        {
            acc = (acc * 100) + (arm.State % 100);
        }

        return acc;
    }

    private static JsonElement InvokeFourArmForkBindings(
        BindingReference binding,
        ImmutableArray<JsonElement> args,
        WorkflowActivationContext context) =>
        binding.Id switch
        {
            "kfk.req1" => Json(11),
            "kfk.req2" => Json(22),
            "kfk.req3" => Json(33),
            "kfk.req4" => Json(44),
            "kfk.id" => args[0],
            "kfk.dl" => JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(5)),
            "kfk.rep" => args[1],
            "kfk.merge" => Json(MergeFourArms(
                args[0].GetInt32(),
                [.. args[1].EnumerateArray().Select(item => new JoinedWorkflowArm<int>(
                    item.GetProperty("arm").GetString()!,
                    item.GetProperty("outcome").GetString()!,
                    item.GetProperty("state").GetInt32()))])),
            _ => throw new InvalidOperationException(binding.Id),
        };

    private static CompiledService CompileKernelSagaCompensationService()
    {
        var definition = Service.Create("kernel-saga-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var forward = definition.Job("forward-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("ksaga.fwd");
        var undo = definition.Job("undo-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("ksaga.undo");

        definition.Workflow("auto-fail-saga", 1, number)
            .Dispatch(
                "step-1",
                forward,
                d => d.Request("ksaga.id", KCompIdentity).Deadline("ksaga.dl", KCompMaxDeadline).OnSuccess("ksaga.rep", KCompReplace, "step-2"),
                p => p.CompensateJob(
                    "undo-step-1",
                    undo,
                    "ksaga.comp.req",
                    KCompSagaReq,
                    onSuccessBinding: "ksaga.comp.apply",
                    onSuccess: KCompSagaApply,
                    deadlineBinding: "ksaga.comp.dl",
                    deadline: KCompSagaDeadline))
            .Dispatch(
                "step-2",
                forward,
                d => d.Request("ksaga.id", KCompIdentity).Deadline("ksaga.dl", KCompMaxDeadline).OnSuccess("ksaga.rep", KCompReplace, "step-3"),
                p => p.Compensate("undo-step-2-sync", "ksaga.comp.sync2", KCompSagaSync2))
            .Dispatch(
                "step-3",
                forward,
                d => d.Request("ksaga.id", KCompIdentity).Deadline("ksaga.dl", KCompMaxDeadline).OnSuccess("ksaga.rep", KCompReplace, "step-4"),
                p => p.CompensateJob(
                    "undo-step-3",
                    undo,
                    "ksaga.comp.req",
                    KCompSagaReq,
                    onSuccessBinding: "ksaga.comp.apply",
                    onSuccess: KCompSagaApply,
                    deadlineBinding: "ksaga.comp.dl",
                    deadline: KCompSagaDeadline))
            .Dispatch(
                "step-4",
                forward,
                d => d.Request("ksaga.id", KCompIdentity).Deadline("ksaga.dl", KCompMaxDeadline).OnSuccess("ksaga.rep", KCompReplace, "done"))
            .End("done");

        definition.Workflow("signal-parked-saga", 1, number)
            .Dispatch(
                "step-1",
                forward,
                d => d.Request("ksaga.id", KCompIdentity).Deadline("ksaga.dl", KCompMaxDeadline).OnSuccess("ksaga.rep", KCompReplace, "step-2"),
                p => p.CompensateJob(
                    "undo-step-1",
                    undo,
                    "ksaga.comp.req",
                    KCompSagaReq,
                    onSuccessBinding: "ksaga.comp.apply",
                    onSuccess: KCompSagaApply,
                    deadlineBinding: "ksaga.comp.dl",
                    deadline: KCompSagaDeadline))
            .Dispatch(
                "step-2",
                forward,
                d => d.Request("ksaga.id", KCompIdentity).Deadline("ksaga.dl", KCompMaxDeadline).OnSuccess("ksaga.rep", KCompReplace, "hold-signal"),
                p => p.Compensate("undo-step-2-sync", "ksaga.comp.sync2", KCompSagaSync2))
            .Signal(
                "hold-signal",
                "saga.resume",
                number,
                "ksaga.sig",
                KCompSagaSig,
                signaled: "park-done")
            .End("park-done");

        var compiled = ServiceCompiler.Compile(definition.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));
    }

    private static JsonElement InvokeSagaCompensationBindings(
        BindingReference binding,
        ImmutableArray<JsonElement> args,
        WorkflowActivationContext context) =>
        binding.Id switch
        {
            "ksaga.id" => args[0],
            "ksaga.dl" => JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(5)),
            "ksaga.rep" => args[1],
            "ksaga.comp.req" => Json((int)args[1].GetProperty("sequence").GetInt64()),
            "ksaga.comp.dl" => JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(5)),
            "ksaga.comp.apply" => Json((args[0].GetInt32() * 10) + args[1].GetInt32()),
            "ksaga.comp.sync2" => Json((args[0].GetInt32() * 10) + 2),
            "ksaga.sig" => Json(args[0].GetInt32() + args[1].GetInt32()),
            _ => throw new InvalidOperationException(binding.Id),
        };

    /// <summary>
    /// Compiles a run of three steps whose first two steps have a synchronous compensation, a parent that calls it, a run
    /// whose second step has a compensation job, and two parents whose rollback begins at the wake of a child or of a fork.
    /// </summary>
    private static CompiledService CompileKernelFailingUndoService()
    {
        var definition = Service.Create("kernel-failing-undo");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var forward = definition.Job("forward-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("kundo.fwd");
        var saga = definition.Workflow("failing-undo-saga", 1, number)
            .Dispatch(
                "step-1",
                forward,
                d => d.Request("kundo.id", KCompIdentity).Deadline("kundo.dl", KCompMaxDeadline).OnSuccess("kundo.rep", KCompReplace, "step-2"),
                p => p.Compensate("undo-step-1", "kundo.undo1", KCompSagaSync2))
            .Dispatch(
                "step-2",
                forward,
                d => d.Request("kundo.id", KCompIdentity).Deadline("kundo.dl", KCompMaxDeadline).OnSuccess("kundo.rep", KCompReplace, "step-3"),
                p => p.Compensate("undo-step-2", "kundo.undo2", KCompSagaSync2))
            .Dispatch(
                "step-3",
                forward,
                d => d.Request("kundo.id", KCompIdentity).Deadline("kundo.dl.past", KCompMaxDeadline).OnSuccess("kundo.rep", KCompReplace, "done"))
            .End("done");
        definition.Workflow("failing-undo-parent", 1, number)
            .Subworkflow("call", saga, "kundo.id", KCompIdentity, "kundo.rep", KCompReplace, next: "parent-done")
            .End("parent-done");

        var other = definition.Job("other-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("kundo.other");
        var undo = definition.Job("undo-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("kundo.undo");
        definition.Workflow("failing-undo-job", 1, number)
            .Dispatch(
                "step-1",
                forward,
                d => d.Request("kundo.id", KCompIdentity).Deadline("kundo.dl", KCompMaxDeadline).OnSuccess("kundo.rep", KCompReplace, "step-2"),
                p => p.Compensate("undo-step-1", "kundo.undo1", KCompSagaSync2))
            .Dispatch(
                "step-2",
                forward,
                d => d.Request("kundo.id", KCompIdentity).Deadline("kundo.dl", KCompMaxDeadline).OnSuccess("kundo.rep", KCompReplace, "step-3"),
                p => p.CompensateJob(
                    "undo-step-2",
                    undo,
                    "kundo.comp.req",
                    KCompSagaReq,
                    onSuccessBinding: "kundo.comp.apply",
                    onSuccess: KCompSagaApply,
                    deadlineBinding: "kundo.comp.dl",
                    deadline: KCompSagaDeadline))
            .Dispatch(
                "step-3",
                other,
                d => d.Request("kundo.id", KCompIdentity).Deadline("kundo.dl", KCompMaxDeadline).OnSuccess("kundo.rep", KCompReplace, "done"))
            .End("done");
        var leaf = definition.Workflow("failing-leaf", 1, number)
            .Dispatch(
                "leaf-step",
                other,
                d => d.Request("kundo.id", KCompIdentity).Deadline("kundo.dl", KCompMaxDeadline).OnSuccess("kundo.rep", KCompReplace, "leaf-done"))
            .End("leaf-done");
        definition.Workflow("failing-undo-child", 1, number)
            .Dispatch(
                "step-1",
                forward,
                d => d.Request("kundo.id", KCompIdentity).Deadline("kundo.dl", KCompMaxDeadline).OnSuccess("kundo.rep", KCompReplace, "call"),
                p => p.Compensate("undo-step-1", "kundo.undo1", KCompSagaSync2))
            .Subworkflow("call", leaf, "kundo.id", KCompIdentity, "kundo.rep", KCompReplace, next: "done")
            .End("done");
        definition.Workflow("failing-undo-fork", 1, number)
            .Fork("split", "a-arm", "b-arm")
            .Dispatch(
                "a-arm",
                forward,
                d => d.Request("kundo.id", KCompIdentity).Deadline("kundo.dl", KCompMaxDeadline).OnSuccess("kundo.rep", KCompReplace, "join"),
                p => p.Compensate("undo-a", "kundo.undo1", KCompSagaSync2))
            .Dispatch(
                "b-arm",
                other,
                d => d.Request("kundo.id", KCompIdentity).Deadline("kundo.dl", KCompMaxDeadline).OnSuccess("kundo.rep", KCompReplace, "join"))
            .JoinAll("join", "done", "kundo.merge", Merge, "a-arm", "b-arm")
            .End("done");

        var compiled = ServiceCompiler.Compile(definition.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));
    }

    private static JsonElement InvokeFailingUndoBindings(
        BindingReference binding,
        ImmutableArray<JsonElement> args,
        WorkflowActivationContext context,
        string scenario) =>
        binding.Id switch
        {
            "kundo.id" => args[0],
            "kundo.rep" => args[1],
            "kundo.dl" => JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(5)),
            "kundo.dl.past" => JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(-5)),
            "kundo.undo1" => scenario == "no-state" ? default : throw new InvalidOperationException("undo-step-1-boom"),
            "kundo.undo2" => args[0],
            "kundo.comp.req" => Json((int)args[1].GetProperty("sequence").GetInt64()),
            "kundo.comp.dl" => JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(5)),
            "kundo.comp.apply" => Json((args[0].GetInt32() * 10) + args[1].GetInt32()),
            _ => throw new InvalidOperationException(binding.Id),
        };

    private static JsonElement InvokeStandardBindings(
        BindingReference binding,
        ImmutableArray<JsonElement> args,
        WorkflowActivationContext context) =>
        binding.Id switch
        {
            "durable.request" => args[0],
            "durable.deadline" => JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(5)),
            "durable.reduce" => args[1],
            _ => throw new InvalidOperationException(binding.Id),
        };

    private static async Task<WorkflowChildSelection> WaitForActiveChildSelectionAsync(
        WorkflowHistoryReader history,
        WorkflowRunIdentity parentIdentity,
        CancellationToken ct)
    {
        WorkflowChildSelection? found = null;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                var sel = await history.ReadChildSelectionAsync(parentIdentity, null, token);
                if (sel is null || sel.Children.Length < 2)
                {
                    return false;
                }

                found = sel;
                return true;
            },
            TimeSpan.FromMinutes(1),
            ct);
        return found ?? throw new InvalidOperationException("Child selection did not materialize.");
    }

    private static async Task WaitForSelectionChainWinnersAsync(
        WorkflowHistoryReader history,
        WorkflowRunIdentity parentIdentity,
        Guid firstWaitId,
        int expectedWinners,
        CancellationToken ct)
    {
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                int winners = 0;
                Guid? cursor = firstWaitId;
                while (cursor is { } id)
                {
                    var sel = await history.ReadChildSelectionAsync(parentIdentity, id, token);
                    if (sel?.Winner is null)
                    {
                        break;
                    }

                    winners++;
                    cursor = sel.Successor;
                }

                return winners >= expectedWinners;
            },
            TimeSpan.FromMinutes(1),
            ct);
    }

    private static async Task WaitForKernelRunStatusAsync(
        NpgsqlDataSource source,
        string serviceSchema,
        string tenant,
        string scope,
        string expectedStatus,
        CancellationToken ct)
    {
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                await using var connScope = await WorkflowConnectionScope.OpenAsync(source, token);
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand(
                    "SELECT status FROM bifrost_server.workflow_run WHERE service_schema = $1 AND tenant = $2 AND scope = $3",
                    conn);
                PgParamBuilder.For(cmd.Parameters)
                    .Text(serviceSchema)
                    .Text(tenant)
                    .Text(scope);
                return await cmd.ExecuteScalarAsync(token) is string st && string.Equals(st, expectedStatus, StringComparison.Ordinal);
            },
            TimeSpan.FromMinutes(1),
            ct);
    }

    private static async Task<(Guid InvocationId, Guid WorkId)> ReadKernelStagedInvocationAsync(
        NpgsqlDataSource source,
        string serviceSchema,
        string tenant,
        string scope,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            """
            SELECT COALESCE(NULLIF(wr.staged_dispatch, '')::jsonb->>'i', NULLIF(cp.staged_dispatch, '')::jsonb->>'i'), wr.active_work_id
            FROM bifrost_server.workflow_run AS wr
            LEFT JOIN LATERAL (
                SELECT wc.staged_dispatch
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                  AND wc.node_key IS NOT NULL
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            WHERE wr.service_schema = $1 AND wr.tenant = $2 AND wr.scope = $3
            """,
            conn);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(tenant)
            .Text(scope);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        Guid invId = Guid.Parse(reader.GetString(0));
        Guid workId = PgRowReader.Over(reader).IsNull(1) ? invId : reader.GetGuid(1);
        return (invId, workId);
    }

    private static async Task<bool> ReadRollbackCompletedFlagAsync(
        IHost host,
        NpgsqlDataSource source,
        string serviceSchema,
        string tenant,
        WorkflowStartReceipt receipt,
        bool useWorkflowKernel,
        CancellationToken ct)
    {
        _ = host;
        _ = useWorkflowKernel;
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            """
            SELECT rb.completed
            FROM bifrost_server.workflow_rollback AS rb
            JOIN bifrost_server.workflow_run AS wr ON wr.run_id = rb.run_id
            WHERE wr.service_schema = $1 AND wr.tenant = $2 AND wr.scope = $3
            """,
            conn);
        PgParamBuilder.For(cmd.Parameters)
            .Text(serviceSchema)
            .Text(tenant)
            .Text(receipt.Scope);
        return await cmd.ExecuteScalarAsync(ct) is true;
    }

    private static async Task<int> CountAllMartenDocsInSchemaAsync(
        NpgsqlDataSource source,
        string documentSchema,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            """
            SELECT (SELECT count(*)::int FROM bifrost_allocation.visit_record WHERE service_schema = $1)
                 + (SELECT count(*)::int FROM bifrost_allocation.work_result WHERE service_schema = $1)
            """,
            conn);
        PgParamBuilder.For(cmd.Parameters).Text(documentSchema);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static void UpdateMax(ref int target, int candidate)
    {
        while (true)
        {
            int cur = Volatile.Read(ref target);
            if (candidate <= cur || Interlocked.CompareExchange(ref target, candidate, cur) == cur)
            {
                return;
            }
        }
    }

    /// <summary>
    /// One host with its own tenant and pool. It runs the service of <see cref="CompileKernelFailingUndoService"/>, or
    /// another service with the same key and jobs.
    /// </summary>
    private sealed class FailingUndoBench : IAsyncDisposable
    {
        private readonly CancellationTokenSource timeout = new(TimeSpan.FromSeconds(60));
        private readonly string prefix;
        private readonly NpgsqlDataSource source;
        private readonly IHost host;
        private readonly AsyncServiceScope scope;

        private FailingUndoBench(string connection, string prefix, NpgsqlDataSource source, IHost host)
        {
            this.Connection = connection;
            this.prefix = prefix;
            this.source = source;
            this.host = host;
            this.scope = host.Services.CreateAsyncScope();
        }

        public CancellationToken Token => this.timeout.Token;

        public string Connection { get; }

        public string Tenant => "tenant-" + this.prefix;

        public IServiceProvider Services => this.scope.ServiceProvider;

        public EmbeddedWorkflowKernelService Kernel => this.host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();

        private string Pool => "undo-pool-" + this.prefix;

        public static async Task<FailingUndoBench> StartAsync(
            Func<BindingReference, ImmutableArray<JsonElement>, WorkflowActivationContext, JsonElement> bindings,
            Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> other,
            Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> undo,
            TimeSpan? admissionWindow = null,
            CompiledService? service = null,
            Action<WolverineOptions>? configure = null)
        {
            string connection = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
            string prefix = "kundo" + Guid.NewGuid().ToString("N")[..12];
            var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connection);
            var bench = new FailingUndoBench(connection, prefix, source, BuildKernelCompositionHost(
                source,
                service ?? CompileKernelFailingUndoService(),
                prefix,
                "tenant-" + prefix,
                "undo-pool-" + prefix,
                useWorkflowKernel: true,
                bindings,
                [
                    ("forward-job", static (_, input, _, _) => ValueTask.FromResult(input + 20)),
                    ("other-job", other),
                    ("undo-job", undo),
                ],
                kernelLeaseDuration: TimeSpan.FromSeconds(2),
                proveAllCompensableVisits: true,
                admissionWindow: admissionWindow,
                configure: configure));
            try
            {
                await EnsureWorkflowStorageAsync(bench.host.Services, connection, bench.Token);
                await bench.host.StartAsync(bench.Token);
                return bench;
            }
            catch
            {
                await bench.DisposeAsync();
                throw;
            }
        }

        /// <summary>Starts a run with the state 5 and gives its identity.</summary>
        public async Task<WorkflowRunIdentity> StartAsync(string workflow)
        {
            var started = (WorkflowStartResult<int>.Accepted)await this.Services.GetRequiredService<IWorkflowRunClient>().StartAsync(
                new WorkflowHandle<int>("kernel-failing-undo", workflow, 1, Schema), 5, workflow + "-1", this.Token);
            await using var cmd = this.source.CreateCommand(
                "SELECT generation, graph_digest, deployment_id FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2");
            PgParamBuilder.For(cmd.Parameters)
                .Text(this.Tenant)
                .Text(started.Receipt.Scope);
            await using var reader = await cmd.ExecuteReaderAsync(this.Token);
            await reader.ReadAsync(this.Token);
            return new WorkflowRunIdentity(
                this.Tenant, started.Receipt.Scope, reader.GetInt64(0), new VersionedKey(workflow, 1), reader.GetString(1))
            {
                ActivationId = reader.GetString(2),
            };
        }

        /// <summary>Waits for the review of the run or for <paramref name="repeated"/>, and checks the stored facts before and after a sweep.</summary>
        public async Task AssertReviewAsync(WorkflowRunIdentity run, string expected, Func<bool> repeated)
        {
            const string Facts =
                """
                SELECT concat_ws(' ',
                    wr.status,
                    'state=' || (SELECT c.state_envelope::text FROM bifrost_server.workflow_checkpoint AS c
                                 WHERE c.run_id = wr.run_id ORDER BY c.revision DESC LIMIT 1),
                    (SELECT string_agg(f.input_kind || ':' || f.node_key || ':' || f.reason || ':' || COALESCE(f.evidence->>'result', '-'), ',')
                     FROM bifrost_server.workflow_decision_failure AS f WHERE f.run_id = wr.run_id),
                    'ledger=' || (SELECT string_agg(l.node_key || ':' || l.rolled_back::text, ',' ORDER BY l.node_key)
                                  FROM bifrost_server.workflow_compensation_ledger AS l WHERE l.tenant = $1),
                    'rollbacks=' || COALESCE((SELECT count(*) || ':' || bool_or(rb.completed)::text
                                              FROM bifrost_server.workflow_rollback AS rb WHERE rb.run_id = wr.run_id HAVING count(*) > 0), '-'),
                    'queued=' || (SELECT count(*) FROM bifrost_server.workflow_queue AS q WHERE q.tenant = $1),
                    'slots=' || (SELECT count(*) FROM bifrost_server.workflow_slot AS s WHERE s.tenant = $1),
                    'leases=' || (SELECT count(*) FROM bifrost_server.workflow_run AS r WHERE r.tenant = $1 AND r.lease_id IS NOT NULL),
                    'intents=' || (SELECT count(*) FROM bifrost_allocation.intent AS i WHERE i.tenant = $1 AND i.outcome_kind IS NULL))
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = $1 AND wr.scope = $2
                """;
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async token => repeated() || await ScalarTextAsync(
                    this.Connection, "SELECT status FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2", token, this.Tenant, run.Scope) == "ReviewRequired",
                TimeSpan.FromSeconds(20),
                this.Token);
            await Assert.That(await ScalarTextAsync(this.Connection, Facts, this.Token, this.Tenant, run.Scope)).IsEqualTo(expected);
            await this.Kernel.SweepPoolAsync(this.Pool, reclaimExpired: true, this.Token, checkTimedHorizon: true);
            await Assert.That(await ScalarTextAsync(this.Connection, Facts, this.Token, this.Tenant, run.Scope)).IsEqualTo(expected)
                .Because("a review is not planned again");
        }

        public async ValueTask DisposeAsync()
        {
            await this.scope.DisposeAsync();
            await this.host.StopAsync(CancellationToken.None);
            this.host.Dispose();
            await this.source.DisposeAsync();
            await DropMultiPoolRowsAndSchemasAsync(this.Connection, this.prefix, [this.Pool]);
            this.timeout.Dispose();
        }
    }

    private sealed class ToggleEffectFreePlan : IWorkerEffectPlan
    {
        public volatile bool AllowEffectFree = true;

        public IReadOnlyCollection<WorkflowEffectIntent> Describe(IsolatedWorkerRequest request) =>
            this.AllowEffectFree
                ? []
                : [new WorkflowEffectIntent(new(request.EffectId, "external"), EffectDestination, Digest("req"), TimeSpan.FromMinutes(1))];
    }

    private sealed class AlwaysAppliedCompensationEvidence : IDurableCompensationEvidence
    {
        public ValueTask<string?> FindAppliedEffectAsync(
            NpgsqlTransaction transaction,
            OutcomeNotification proof,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult<string?>($"applied-{proof.Address.InvocationId:N}");
    }

    private sealed class AuthorWorkRerunAccess : IWorkflowWorkRerunAccess
    {
        public ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal,
            DispatchIntent original,
            WorkflowWorkRerun rerun,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.ActorId == "author" && principal.TenantId == rerun.Parent.Tenant);
    }

    private sealed record SubworkflowParityObservation(
        WorkflowCompletion<int> Completion,
        WorkflowSnapshot<int> Snapshot,
        EdgeKind? TerminalOutcome,
        int MartenDocumentCount,
        long AllocatorIntentCount);

    private sealed record FirstChildParityObservation(
        int FinalState,
        EdgeKind? TerminalOutcome,
        int MaxConcurrentObserved,
        string? FirstSelectionWinnerKey,
        int SelectionChainLength,
        int MartenDocumentCount,
        long AllocatorIntentCount);

    private sealed record ForkJoinRaceObservation(
        WorkflowCompletion<int> Completion,
        int FinalState,
        int PostJoinExecutionCount,
        int MartenDocumentCount,
        long AllocatorIntentCount);

    private sealed record SagaCompensationObservation(
        EdgeKind? TerminalOutcome,
        int FinalState,
        ImmutableArray<int> UnwindOrders,
        bool RollbackCompleted,
        int UndoStep3Attempts,
        int MartenDocumentCount,
        long AllocatorIntentCount);
}
