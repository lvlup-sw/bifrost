// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelTimedWaits.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Wolverine;

#pragma warning disable BF113 // These fixtures deliberately leave review-required dispatches suspended without a reducer.

namespace Bifrost.Durable.Tests;

internal sealed record KernelTimedWaitOrder(
    int Value,
    DateTimeOffset Deadline,
    int CooldownMs = 90,
    int WarmupMs = 80,
    string Status = "new");

[Service("kernel-timed-wait-proof")]
[IncludesWorkflow<FluentTimedRetryWorkflow>]
[IncludesWorkflow<ImperativeTimedRetryWorkflow>]
[IncludesWorkflow<FluentSleepWorkflow>]
[IncludesWorkflow<ImperativeSleepWorkflow>]
internal static partial class KernelTimedWaitCatalog
{
    public static Pool TimedPool { get; } = new("timed-pool");

    public static Job<int, int> Execute { get; } = new("execute", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "durable.value",
        Pool = TimedPool,
        HandlerKey = "kerneltimed.execute",
        Recovery = JobRecovery.Idempotent,
    };
}

[Workflow("fluent-timed-retry", 1, "kernel.timed.order.v1")]
internal sealed class FluentTimedRetryWorkflow : Workflow<KernelTimedWaitOrder>
{
    public override WorkflowPlan<KernelTimedWaitOrder> Flow =>
    [
        Step("prepare", static s => s with { Value = s.Value + 1, Status = "prepared" }),
        Dispatch(
            "primary",
            KernelTimedWaitCatalog.Execute,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "completed" },
            onFailure: static (s, _) => s with { Status = "failed" },
            ifFailed: Finish("failed-end"),
            policy: new(Retry: new RetryPolicy(3, TimeSpan.FromMilliseconds(1500)))),
        Finish("settled"),
    ];
}

internal sealed class ImperativeTimedRetryWorkflow : IWorkflow<KernelTimedWaitOrder>
{
    [DurableBody("imperative-timed-retry", 1, "kernel.timed.order.v1")]
    private static async WorkflowTask<KernelTimedWaitOrder> ExecuteAsync(
        WorkflowContext<KernelTimedWaitOrder> workflow,
        KernelTimedWaitOrder state)
    {
        state = workflow.Step("prepare", state with { Value = state.Value + 1, Status = "prepared" });
        var outcome = await workflow.DispatchOutcomeAsync(
            "primary",
            KernelTimedWaitCatalog.Execute,
            state.Value,
            state.Deadline,
            policy: new(Retry: new RetryPolicy(3, TimeSpan.FromMilliseconds(1500))));
        switch (outcome)
        {
            case DispatchOutcome<int>.Succeeded ok:
                state = state with { Value = ok.Result, Status = "completed" };
                break;
            case DispatchOutcome<int>.Failed:
                return workflow.Finish("failed-end", state with { Status = "failed" });
        }

        return workflow.Finish("settled", state);
    }
}

[Workflow("fluent-sleep", 1, "kernel.timed.order.v1")]
internal sealed class FluentSleepWorkflow : Workflow<KernelTimedWaitOrder>
{
    public override WorkflowPlan<KernelTimedWaitOrder> Flow =>
    [
        Delay("warmup-sleep", static s => TimeSpan.FromMilliseconds(s.WarmupMs)),
        Step("after-warmup", static s => s with { Value = s.Value + 5, Status = "warmed" }),
        Dispatch(
            "compute",
            KernelTimedWaitCatalog.Execute,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "computed" },
            onFailure: static (s, _) => s with { Status = "compute-failed" },
            ifFailed: Finish("compute-fail")),
        Delay("cooldown-sleep", static s => TimeSpan.FromMilliseconds(s.CooldownMs)),
        Delay("final-sleep", TimeSpan.FromMilliseconds(60)),
        Step("finalize", static s => s with { Value = s.Value + 3, Status = "settled" }),
        Finish("done"),
    ];
}

internal sealed class ImperativeSleepWorkflow : IWorkflow<KernelTimedWaitOrder>
{
    [DurableBody("imperative-sleep", 1, "kernel.timed.order.v1")]
    private static async WorkflowTask<KernelTimedWaitOrder> ExecuteAsync(
        WorkflowContext<KernelTimedWaitOrder> workflow,
        KernelTimedWaitOrder state)
    {
        await workflow.DelayAsync("warmup-sleep", TimeSpan.FromMilliseconds(state.WarmupMs));
        state = workflow.Step("after-warmup", state with { Value = state.Value + 5, Status = "warmed" });
        var outcome = await workflow.DispatchOutcomeAsync(
            "compute",
            KernelTimedWaitCatalog.Execute,
            state.Value,
            state.Deadline);
        switch (outcome)
        {
            case DispatchOutcome<int>.Succeeded ok:
                state = state with { Value = ok.Result, Status = "computed" };
                break;
            case DispatchOutcome<int>.Failed:
                return workflow.Finish("compute-fail", state with { Status = "compute-failed" });
        }

        await workflow.DelayAsync("cooldown-sleep", TimeSpan.FromMilliseconds(state.CooldownMs));
        await workflow.DelayAsync("final-sleep", TimeSpan.FromMilliseconds(60));
        state = workflow.Step("finalize", state with { Value = state.Value + 3, Status = "settled" });
        return workflow.Finish("done", state);
    }
}

/// <summary>
/// Differential parity and crash-recovery suite for v4.2.0 Layer 1 (#593): positive-delay bounded retries
/// (<c>Retry.Delay &gt; TimeSpan.Zero</c>) and <c>NodeKind.Sleep</c> (<c>Delay</c> / <c>DelayAsync</c>) on
/// <c>bifrost_server.workflow_queue</c> (<c>not_before</c>, <c>queue_kind</c>) with zero Marten documents
/// and zero <c>bifrost_allocation.intent</c> rows.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task KernelTimedRetryReleasesPerTenantSlotDuringBackoffReplaysMemoAndMatchesParity(bool imperative)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        var peer = await RunTimedRetrySlotReleaseArmAsync(!imperative, deadline, useWorkflowKernel: true, ct);
        var kernelObs = await RunTimedRetrySlotReleaseArmAsync(imperative, deadline, useWorkflowKernel: true, ct);

        await Assert.That(kernelObs.FirstCompletion).IsEqualTo(peer.FirstCompletion);
        await Assert.That(kernelObs.FirstSnapshot).IsEqualTo(peer.FirstSnapshot);
        await Assert.That(kernelObs.SecondCompletion).IsEqualTo(peer.SecondCompletion);
        await Assert.That(kernelObs.SecondCompletedBeforeFirstRetry).IsTrue();
        await Assert.That(peer.SecondCompletedBeforeFirstRetry).IsTrue();
        await Assert.That(kernelObs.FirstAttempts).IsEqualTo(2);
        await Assert.That(peer.FirstAttempts).IsEqualTo(2);
        await Assert.That(kernelObs.FirstMemoExecutions).IsEqualTo(1);
        await Assert.That(peer.FirstMemoExecutions).IsEqualTo(1);
        await Assert.That(kernelObs.ParkedAttemptHistoryCount).IsEqualTo(1);
        await Assert.That(kernelObs.SettledAttemptHistoryCount).IsEqualTo(3);
        await Assert.That(kernelObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelObs.AllocatorIntentCount).IsEqualTo(0L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task KernelSleepStartDispatchDynamicAndChainedSleepsMatchParityWithZeroDocuments(bool imperative)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        var peer = await RunSleepWorkflowParityArmAsync(!imperative, deadline, useWorkflowKernel: true, ct);
        var kernelObs = await RunSleepWorkflowParityArmAsync(imperative, deadline, useWorkflowKernel: true, ct);

        await Assert.That(kernelObs.Completion).IsEqualTo(peer.Completion);
        await Assert.That(kernelObs.Snapshot).IsEqualTo(peer.Snapshot);
        await Assert.That(kernelObs.Snapshot.State.Status).IsEqualTo("settled");
        await Assert.That(kernelObs.Snapshot.State.Value).IsEqualTo(58);
        await Assert.That(kernelObs.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(kernelObs.TerminalOutcome).IsEqualTo(peer.TerminalOutcome);
        await Assert.That(kernelObs.ComputeInvocations).IsEqualTo(1);
        await Assert.That(peer.ComputeInvocations).IsEqualTo(1);
        await Assert.That(kernelObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelObs.AllocatorIntentCount).IsEqualTo(0L);
        await Assert.That(kernelObs.RemainingQueueRows).IsEqualTo(0L);
    }

    [Test]
    [RecoveryCase("Sleeping", CountHost.Embedded)]
    public async Task KernelSleepRecoversAcrossHostShutdownAndWakesOnSecondHost()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-sleep-ha";
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        int computeCallsHost1 = 0;
        int computeCallsHost2 = 0;
        Guid cooldownTicket = Guid.Empty;

        async Task<(WorkflowStartReceipt Receipt, WorkflowRunId RunId)> StartSleepingRunAsync(IHost host)
        {
            await using var scope = host.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var started = (WorkflowStartResult<KernelTimedWaitOrder>.Accepted)await client.StartAsync(
                KernelTimedWaitCatalog.Workflows.FluentSleepV1,
                new KernelTimedWaitOrder(10, deadline, CooldownMs: 600_000),
                "ha-sleep-" + Guid.NewGuid().ToString("N"),
                ct);
            return (started.Receipt, started.Run.Id);
        }

        async Task WaitForCooldownAsync(NpgsqlDataSource source, WorkflowStartReceipt receipt)
        {
            await using var probeConnScope = await WorkflowConnectionScope.OpenAsync(source, ct);
            var probeConn = probeConnScope.Connection;
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async token =>
                {
                    await using var cmd = new NpgsqlCommand(
                        """
                        SELECT wq.invocation_id
                        FROM bifrost_server.workflow_run AS wr
                        JOIN bifrost_server.workflow_queue AS wq
                          ON wq.tenant = wr.tenant
                         AND wq.workflow_name = wr.workflow_name
                         AND wq.workflow_version = wr.workflow_version
                         AND wq.scope = wr.scope
                        WHERE wr.tenant = $1
                          AND wr.workflow_name = $2
                          AND wr.workflow_version = $3
                          AND wr.scope = $4
                          AND wr.status = 'Waiting' AND wr.current_node = 'cooldown-sleep'
                          AND wq.queue_kind = 2
                        """,
                        probeConn);
                    PgParamBuilder.For(cmd.Parameters)
                        .Text(tenant)
                        .Text(receipt.Workflow)
                        .Int(receipt.Version)
                        .Text(receipt.Scope);
                    if (await cmd.ExecuteScalarAsync(token) is not Guid ticket)
                    {
                        return false;
                    }

                    cooldownTicket = ticket;
                    return true;
                },
                TimeSpan.FromMinutes(1),
                ct);
        }

        try
        {
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
            WorkflowStartReceipt receipt;
            WorkflowRunId runId;
            using (var host1 = BuildKernelTimedWaitHost(
                source,
                prefix,
                tenant,
                useWorkflowKernel: true,
                perTenantLimit: 4,
                (_, input, _, _) =>
                {
                    Interlocked.Increment(ref computeCallsHost1);
                    return ValueTask.FromResult(input + 40);
                }))
            {
                await EnsureWorkflowStorageAsync(host1.Services, ct);
                await host1.StartAsync(ct);

                (receipt, runId) = await StartSleepingRunAsync(host1);
                await WaitForCooldownAsync(source, receipt);

                await host1.StopAsync(ct);
            }

            await Assert.That(await MakeCooldownDueAsync(source, tenant, receipt.Scope, cooldownTicket, ct)).IsEqualTo(1);

            using (var host2 = BuildKernelTimedWaitHost(
                source,
                prefix,
                tenant,
                useWorkflowKernel: true,
                perTenantLimit: 4,
                (_, input, _, _) =>
                {
                    Interlocked.Increment(ref computeCallsHost2);
                    return ValueTask.FromResult(input + 40);
                }))
            {
                await host2.StartAsync(ct);

                await using var scope2 = host2.Services.CreateAsyncScope();
                var client2 = scope2.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                var attached = (await client2.GetRunAsync(KernelTimedWaitCatalog.Workflows.FluentSleepV1, runId, ct))!;
                var completion = await attached.WaitForCompletionAsync(ct);
                var snapshot = await attached.GetSnapshotAsync(ct);

                await Assert.That(completion is WorkflowCompletion<KernelTimedWaitOrder>.Succeeded).IsTrue();
                await Assert.That(snapshot.State.Status).IsEqualTo("settled");
                await Assert.That(snapshot.State.Value).IsEqualTo(58);
                await Assert.That(Volatile.Read(ref computeCallsHost1)).IsEqualTo(1);
                await Assert.That(Volatile.Read(ref computeCallsHost2)).IsEqualTo(0);

                var (_, _, _, martenDocs, intentRows) =
                    await InspectRunStorageAsync(host2, source, prefix, tenant, receipt, useWorkflowKernel: true, ct);
                await Assert.That(martenDocs).IsEqualTo(0);
                await Assert.That(intentRows).IsEqualTo(0L);

                await host2.StopAsync(ct);
            }
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
        }
    }

    /// <summary>Makes the timer of one sleeping run due with its queue row, and returns the number of queue rows that became due.</summary>
    private static async Task<int> MakeCooldownDueAsync(NpgsqlDataSource source, string tenant, string scope, Guid ticket, CancellationToken cancellationToken)
    {
        Action<PgParamBuilder> ofTicket = bind => bind.Uuid("ticket", ticket);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, cancellationToken);
        return await RunGatedFixtureWrite.RunAsync(
            connectionScope.Connection,
            tenant,
            scope,
            [
                new(
                    RunGatedTable.Timer,
                    $"""
                    UPDATE bifrost_server.workflow_timer AS t SET due_at = @past
                    FROM {RunGatedFixtureWrite.Held}
                    WHERE (t.tenant, t.workflow_name, t.workflow_version, t.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)
                      AND t.timer_id = @ticket AND t.status = 'Pending'
                    """,
                    ofTicket),
                new(
                    RunGatedTable.Queue,
                    $"""
                    UPDATE bifrost_server.workflow_queue AS q SET not_before = @past
                    FROM {RunGatedFixtureWrite.Held}
                    WHERE (q.tenant, q.workflow_name, q.workflow_version, q.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)
                      AND q.invocation_id = @ticket AND q.queue_kind = 2 AND q.not_before > @past
                    """,
                    ofTicket),
            ],
            cancellationToken);
    }

    /// <summary>A busy sweep cannot delay another pool or discard flags merged during its own pass.</summary>
    /// <returns>A task that completes when both pools have swept.</returns>
    [Test]
    public async Task IndependentPoolSweepsDoNotDropTimedOrReclaimRequestsWhileBusy(CancellationToken ct)
    {
        await using var page = await TimedPage.StartAsync();
        var service = page.KernelService;
        await service.WaitForIdleAsync(ct);
        string slow = page.Host.PhysicalPool;
        string fast = page.Kernel("-late").PoolName;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var otherPool = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var followUp = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bound.CancelAfter(TestTiming.Deadline(TimeSpan.FromSeconds(20)));
        service.BeforePoolSweepProbe = ObserveAsync;
        var first = service.SweepPoolAsync(slow, reclaimExpired: false, bound.Token);
        try
        {
            await entered.Task.WaitAsync(bound.Token);
            await service.SweepPoolAsync(slow, reclaimExpired: true, bound.Token);
            await service.SweepPoolAsync(slow, reclaimExpired: false, bound.Token, checkTimedHorizon: true);
            await service.SweepPoolAsync(fast, reclaimExpired: false, bound.Token, checkTimedHorizon: true);
            await otherPool.Task.WaitAsync(bound.Token);
            await Assert.That(followUp.Task.IsCompleted).IsFalse();
            released.TrySetResult();
            await followUp.Task.WaitAsync(bound.Token);
        }
        finally
        {
            released.TrySetResult();
            await first;
            service.BeforePoolSweepProbe = null;
        }

        async ValueTask ObserveAsync(string pool, bool reclaim, bool timed, CancellationToken token)
        {
            if (pool == fast && timed && entered.Task.IsCompleted && !released.Task.IsCompleted)
            {
                otherPool.TrySetResult();
            }

            if (pool == slow && entered.TrySetResult())
            {
                await released.Task.WaitAsync(token);
            }
            else if (pool == slow && timed && reclaim)
            {
                followUp.TrySetResult();
            }
        }
    }

    [Test]
    public async Task KernelCancellationWhileSleepingOrBackingOffClearsQueueAndPreventsFurtherExecution()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-cancel-timed";
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        int retryCalls = 0;
        int sleepComputeCalls = 0;

        ValueTask<int> ExecuteBeforeCancellationAsync(IServiceProvider _, int input, JobAttemptContext attempt, CancellationToken token)
        {
            if (input == 500)
            {
                Interlocked.Increment(ref retryCalls);
                throw new InvalidOperationException("transient-before-cancel");
            }

            Interlocked.Increment(ref sleepComputeCalls);
            return ValueTask.FromResult(input + 1);
        }

        try
        {
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
            using var host = BuildKernelTimedWaitHost(
                source,
                prefix,
                tenant,
                useWorkflowKernel: true,
                perTenantLimit: 4,
                ExecuteBeforeCancellationAsync);

            await EnsureWorkflowStorageAsync(host.Services, ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();

            string runSuffix = Guid.NewGuid().ToString("N");
            var sleepingStart = (WorkflowStartResult<KernelTimedWaitOrder>.Accepted)await client.StartAsync(
                KernelTimedWaitCatalog.Workflows.FluentSleepV1,
                new KernelTimedWaitOrder(10, deadline, WarmupMs: 600_000),
                "cancel-while-sleeping-" + runSuffix,
                ct);
            await WaitForQueueKindAsync(source, tenant, sleepingStart.Receipt, expectedQueueKind: 2, ct);
            _ = await sleepingStart.Run.RequestCancellationAsync(ct);
            var sleepCancelled = await sleepingStart.Run.WaitForCompletionAsync(ct);
            await Assert.That(sleepCancelled is WorkflowCompletion<KernelTimedWaitOrder>.Cancelled).IsTrue();

            var retryStart = (WorkflowStartResult<KernelTimedWaitOrder>.Accepted)await client.StartAsync(
                KernelTimedWaitCatalog.Workflows.FluentTimedRetryV1,
                new KernelTimedWaitOrder(499, deadline),
                "cancel-while-backing-off-" + runSuffix,
                ct);
            await WaitForQueueKindAsync(source, tenant, retryStart.Receipt, expectedQueueKind: 1, ct);
            _ = await retryStart.Run.RequestCancellationAsync(ct);
            var retryCancelled = await retryStart.Run.WaitForCompletionAsync(ct);
            await Assert.That(retryCancelled is WorkflowCompletion<KernelTimedWaitOrder>.Cancelled).IsTrue();

            var kernel = host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            await kernel.SweepPoolAsync(prefix, reclaimExpired: true, ct, checkTimedHorizon: true);
            await kernel.SweepPoolAsync("__kernel_ctrl:" + prefix + "doc", reclaimExpired: true, ct, checkTimedHorizon: true);
            await Assert.That(Volatile.Read(ref sleepComputeCalls)).IsEqualTo(0);
            await Assert.That(Volatile.Read(ref retryCalls)).IsEqualTo(1);
            await Assert.That(await sleepingStart.Run.WaitForCompletionAsync(ct) is WorkflowCompletion<KernelTimedWaitOrder>.Cancelled).IsTrue();
            await Assert.That(await retryStart.Run.WaitForCompletionAsync(ct) is WorkflowCompletion<KernelTimedWaitOrder>.Cancelled).IsTrue();

            await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
            var conn = connScope.Connection;
            await using var queueCountCmd = new NpgsqlCommand(
                """
                SELECT count(*) FROM bifrost_server.workflow_queue
                WHERE tenant = $1 AND ((workflow_name = $2 AND workflow_version = $3 AND scope = $4)
                                    OR (workflow_name = $5 AND workflow_version = $6 AND scope = $7))
                """,
                conn);
            PgParamBuilder.For(queueCountCmd.Parameters).Text(tenant);
            foreach (var receipt in new[] { sleepingStart.Receipt, retryStart.Receipt })
            {
                PgParamBuilder.For(queueCountCmd.Parameters)
                    .Text(receipt.Workflow)
                    .Int(receipt.Version)
                    .Text(receipt.Scope);
            }

            long remainingQueue = (long)(await queueCountCmd.ExecuteScalarAsync(ct))!;
            await Assert.That(remainingQueue).IsEqualTo(0L);

            await host.StopAsync(ct);
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
        }
    }

    /// <summary>
    /// A claimed page of due sleeps, signal timeouts and approval timeouts is applied as one set: the page has one clock
    /// sample, each run advances one time, and each local and pool place comes back.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ADuePageOfTimersOfEachKindIsAppliedAsOneSet()
    {
        await using var page = await TimedPage.StartAsync();
        var runs = await page.ParkAsync(4, "nap-then-work", "signal-then-work", "approval-then-work");
        await Assert.That(await page.MakeDueAsync()).IsEqualTo(12);

        await page.SweepAsync();
        await page.WaitForEndAsync(runs);

        await Assert.That(await page.DistinctCallsAsync()).IsEqualTo(1L).Because("one call applies the 12 timers of the page");
        await page.AssertEachRunWorkedOnceAsync(runs);
    }

    /// <summary>
    /// The call of a page fails for a reason that is not one item, as a deadlock does. The host applies the items one at a
    /// time in the same sweep, so no run waits for the end of its claim. The total of the fault comes from a sequence, which
    /// does not roll back, so it counts the timers that fire over all transactions.
    /// </summary>
    /// <param name="afterAnItemFault">
    /// True when the page first fails for one item, and the fault comes between the single calls of the kernel.
    /// </param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ADeadlockInTheCallOfAPageStillAdvancesEachRunInTheSameSweep(bool afterAnItemFault)
    {
        await using var page = await TimedPage.StartAsync(ownDatabase: true);
        var runs = await page.ParkAsync(8, "nap-then-work");

        await page.InstallTimerFaultAsync(afterAnItemFault
            ? "IF fired = 2 THEN RAISE SQLSTATE '22000'; ELSIF total = 5 THEN RAISE SQLSTATE '40P01'; END IF;"
            : "IF fired = 2 THEN RAISE SQLSTATE '40P01'; END IF;");
        await Assert.That(await page.MakeDueAsync()).IsEqualTo(8);

        await page.SweepAsync();
        await page.WaitForEndAsync(runs);
        await Assert.That(await page.CountTimersOfFirstClaimAsync()).IsEqualTo(8L).Because("no timer of the page stays for a later claim");
        await page.AssertEachRunWorkedOnceAsync(runs);
        await Assert.That(await page.CountTimersAsync("Pending")).IsEqualTo(0L);
    }

    /// <summary>
    /// One page has a run that another session holds, a run that another host served after the claim, and a timer that the
    /// store refuses. Each one keeps its own result, and the other runs of the page advance. The next claim of the held run
    /// and of the refused run finds them as they were.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task AHeldRunAStaleRunAndAnItemFaultDoNotStopTheOtherRunsOfThePage()
    {
        await using var page = await TimedPage.StartAsync(ownDatabase: true);
        var runs = await page.ParkAsync(6, "nap-then-work");
        var (held, refused, stale) = (runs[0], runs[1], runs[2]);
        var others = runs[2..];
        await page.InstallTimerFaultAsync($"IF NEW.scope = '{refused.Scope}' THEN RAISE SQLSTATE '22000'; END IF;");
        var due = await page.MakeDueAndClaimAsync();
        await Assert.That(due.Count).IsEqualTo(6);

        var failures = new ConcurrentQueue<Exception>();
        await page.ApplyAsync([due.Single(item => item.Run.Scope == stale.Scope)], failures.Enqueue, CancellationToken.None);
        await page.WaitForEndAsync([stale]);
        await using (var holderScope = await WorkflowConnectionScope.OpenAsync(page.Host.Database))
        await using (var hold = await holderScope.Connection.BeginTransactionAsync())
        {
            var holder = holderScope.Connection;
            await using (var lockRun = new NpgsqlCommand("SELECT 1 FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2 FOR UPDATE", holder, hold))
            {
                PgParamBuilder.For(lockRun.Parameters)
                    .Text(held.Tenant)
                    .Text(held.Scope);
                await Assert.That(await lockRun.ExecuteScalarAsync()).IsEqualTo(1);
            }

            await page.ApplyAsync(due, failures.Enqueue, CancellationToken.None).WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(10)));
            await page.WaitForEndAsync(others);
            await Assert.That((await page.Host.ReadRunOrKernelAsync(refused))!.NextNode).IsEqualTo("nap");
            await hold.RollbackAsync();
        }

        await Assert.That(failures).IsEmpty().Because("each of the three runs has a result and no exception");
        await page.AssertEachRunWorkedOnceAsync(others);

        await page.RemoveTimerFaultAsync();
        await Assert.That(await page.MakeDueAsync()).IsEqualTo(2);
        await page.SweepAsync();
        await page.WaitForEndAsync([held, refused]);
        await page.AssertEachRunWorkedOnceAsync([held, refused, .. others]);
    }

    /// <summary>
    /// A page has more successors than the pool has places, and its successors are in two pools. Each pool gets one call,
    /// the successors with no place wait in the queue of their pool, and each run works one time.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task APageWithMoreSuccessorsThanPlacesInTwoPoolsStartsEachStepOnce()
    {
        await using var page = await TimedPage.StartAsync(places: 2);
        var runs = await page.ParkAsync(6, "nap-then-work", "nap-then-late");
        await Assert.That(await page.MakeDueAsync()).IsEqualTo(12);

        await page.SweepAsync();
        await page.WaitForEndAsync(runs);

        await Assert.That(await page.DistinctCallsAsync()).IsEqualTo(2L).Because("each successor pool gets one call");
        await page.AssertEachRunWorkedOnceAsync(runs);
    }

    /// <summary>
    /// A kernel that lost the answer of a committed call sends its items again. The run that the first call advanced is a
    /// duplicate, and the lease that nobody owns ends at once, so the pool recovers its step. The other leases stay. The test
    /// starts no granted step itself.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ALeaseWhoseGrantWasLostEndsWhenThePageIsSentAgain()
    {
        await using var page = await TimedPage.StartAsync(ownDatabase: true);
        var runs = await page.ParkAsync(3, "nap-then-work");
        var due = (await page.MakeDueAndClaimAsync()).OrderBy(static item => item.Run.Scope, StringComparer.Ordinal).ToArray();
        await Assert.That(due.Length).IsEqualTo(3);
        var inputs = due.Select(static item => WorkflowKernel.WaitInput.Timer(
            WorkflowKernel.RunKey.From(item.Tenant, item.Run.WorkflowName, item.Run.WorkflowVersion, item.Run.Scope),
            WorkflowKernel.TimerInput.Sleep,
            WorkflowKernel.VisitId.From(item.CursorId),
            wakeToken: null).WithProposal(new WorkflowKernel.WaitProposal(
                WorkflowKernel.RunRevision.From(item.Revision),
                WorkflowKernel.WaitSuccessor.Dispatch(
                    "work",
                    WorkflowKernel.InvocationId.From(Guid.CreateVersion7()),
                    new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(Guid.CreateVersion7()), WorkflowKernel.LeaseId.From(Guid.CreateVersion7())),
                    Guid.NewGuid().ToString("N"),
                    pool: null),
                "7"))).ToArray();

        var kernel = page.Kernel();
        var options = page.KernelService.CreateWaitHost(kernel).Options(page.Host.PhysicalPool, waitForLock: false);
        var lost = await kernel.ApplyWaitInputPageAsync([inputs[0]], options, reportFailure: null, CancellationToken.None);
        await Assert.That(lost[0]!.Code).IsEqualTo(WorkflowKernel.WaitInputCode.Applied);
        await page.InstallTimerFaultAsync("IF fired = 2 THEN RAISE SQLSTATE '40P01'; END IF;");

        var failures = new List<Exception>();
        var published = new List<(int Index, long Fired)>();
        var answers = await kernel.ApplyWaitInputPageAsync(inputs, options, failures.Add, CancellationToken.None, Publish);

        await Assert.That(published).IsEquivalentTo([(0, 1L), (1, 2L), (2, 3L)], TUnit.Assertions.Enums.CollectionOrdering.Matching)
            .Because("the host gets each answer after its own commit and before the next call, so a granted step starts in its lease");
        await Assert.That(failures.Count).IsEqualTo(1);
        await Assert.That(answers.Select(static answer => answer!.Code).ToArray()).IsEquivalentTo(
            [WorkflowKernel.WaitInputCode.Duplicate, WorkflowKernel.WaitInputCode.Applied, WorkflowKernel.WaitInputCode.Applied],
            TUnit.Assertions.Enums.CollectionOrdering.Matching);

        await page.SweepAsync();
        await page.WaitForEndAsync([runs.Single(run => run.Scope == due[0].Run.Scope)]);
        await Assert.That((long)(await page.Host.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND status = 'Running' AND lease_expires_at > clock_timestamp()",
            page.Tenant))!).IsEqualTo(2L);

        void Publish(int index, WorkflowKernel.WaitInputResult answer)
        {
            using var count = page.Host.Database.CreateCommand(
                "SELECT count(*) FROM bifrost_server.workflow_timer WHERE tenant = $1 AND status = 'Fired'");
            PgParamBuilder.For(count.Parameters).Text(page.Tenant);
            published.Add((index, (long)count.ExecuteScalar()!));
        }
    }

    /// <summary>A host with timed runs of one tenant, whose timers become due only when the test says so.</summary>
    private sealed partial class TimedPage : IAsyncDisposable
    {
        private const int Input = 7;
        private readonly string schema = "ktp" + Guid.NewGuid().ToString("N")[..16];
        private readonly ConcurrentQueue<int> works = new();
        private WorkflowTransactionTests.OwnedDatabase? database;
        private int started;

        private TimedPage()
        {
        }

        public string Tenant { get; } = Guid.NewGuid().ToString("N");

        public Fixture Host { get; private set; } = null!;

        public EmbeddedWorkflowKernelService KernelService => this.Host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();

        public DurableWorkflowClient Client => new(
            this.Host.Coordinator, new WaitProtocolStartPolicy(), new RemoteJobPrincipal { TenantId = this.Tenant, ActorId = "caller" }, JsonSerializerOptions.Web);

        /// <summary>Starts a host. A test that installs a timer fault needs <paramref name="ownDatabase"/>.</summary>
        public static async Task<TimedPage> StartAsync(int places = 16, bool ownDatabase = false, int maxOwned = 8)
        {
            var page = new TimedPage();
            if (ownDatabase)
            {
                page.database = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(CancellationToken.None);
            }

            page.Host = await page.StartHostAsync(places, maxOwned);
            return page;
        }

        public Task<Fixture> StartHostAsync(int places = 16, int maxOwned = 8) => Fixture.StartAsync(
            service: Program(),
            connectionString: this.database?.ConnectionString,
            providerSchema: this.schema,
            physicalPool: Pool + this.schema,
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = maxOwned, ScanBatch = Math.Max(16, maxOwned) },
            allocationLimits: new() { Pool = places, PerTenant = places },
            pending: new() { Pool = 64, PerTenant = 64 },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            productionFastPath: true,
            useWorkflowKernel: true,
            bindEveryJob: true,
            configureRoute: static route => route.Job.Name == "late" ? route with { Pool = route.Pool + "-late" } : route,
            configureHost: static options => options.Services.RemoveAll<IDurableCompensationEvidence>(),
            customBindings: ParentWakePageBinding,
            inProcessWorker: async (value, _, token) =>
            {
                if (value == ArmWork)
                {
                    await this.armsMayEnd.Task.WaitAsync(token);
                    return value;
                }

                if (value == HeldWork)
                {
                    return await this.RunHeldWorkAsync(value, token);
                }

                this.works.Enqueue(value);
                return value == FailingWork ? throw new InvalidOperationException("The work of a failing child.") : value * 2;
            });

        /// <summary>Replaces a host that stopped by a fresh one with the same store.</summary>
        public async Task RestartAsync(Func<string, Task> whileStopped)
        {
            await this.Host.DisposeAsync();
            await whileStopped(this.schema);
            this.Host = await this.StartHostAsync();
        }

        /// <summary>Starts <paramref name="count"/> runs of each workflow. Each run then waits for a timer that is one hour away.</summary>
        public async Task<List<WorkflowRunIdentity>> ParkAsync(int count, params string[] workflows)
        {
            var client = this.Client;
            var runs = new List<WorkflowRunIdentity>();
            foreach (string workflow in workflows)
            {
                for (int index = 0; index < count; index++)
                {
                    runs.Add(IdentityFromReceipt(AcceptedReceipt(await client.StartWorkflowAsync(
                        new WorkflowHandle<int>("kernel-timed-page", workflow, 1, Schema), Input, $"{workflow}-{this.started++}"))));
                }
            }

            return runs;
        }

        /// <summary>
        /// Makes each open timer of the tenant due with its queue row, in one commit. The write holds the run rows first, as
        /// the kernel does, so it cannot deadlock with a sweep of the host.
        /// </summary>
        public Task<int> MakeDueAsync() => this.MakeDueAsync(this.Host.Database);

        public async Task<int> MakeDueAsync(NpgsqlDataSource source, string? pool = null)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
            return await RunGatedFixtureWrite.MakeWaitsDueAsync(connectionScope.Connection, this.Tenant, pool: pool);
        }

        public Task SweepAsync() =>
            this.KernelService.SweepPoolAsync(this.Host.PhysicalPool, reclaimExpired: true, CancellationToken.None, checkTimedHorizon: true);

        /// <summary>
        /// Makes each open timer due and claims the page for the test. The rows become due in a pool that no host serves, so
        /// a sweep of the host cannot claim them first. They then go back to their pool.
        /// </summary>
        public async Task<List<WorkflowKernel.DueSleepCursor>> MakeDueAndClaimAsync()
        {
            int count = await this.MakeDueAsync(this.Host.Database, this.Aside);
            var due = (await this.Kernel().ClaimDueWaitsWithHorizonAsync(this.Aside, 64, [], [], CancellationToken.None)).Items;
            await Assert.That(due.Count).IsEqualTo(count);
            _ = await this.Host.ExecuteEffectFixtureSqlAsync(
                "UPDATE bifrost_server.workflow_queue SET pool = $3 WHERE tenant = $1 AND pool = $2", this.Tenant, this.Aside, this.Host.PhysicalPool);
            return due;
        }

        /// <summary>Applies a page that the test claimed, as the sweep of the host does.</summary>
        public Task ApplyAsync(IReadOnlyList<WorkflowKernel.DueSleepCursor> due, Action<Exception> report, CancellationToken cancellationToken) =>
            EmbeddedWorkflowKernelStore.ApplyDueKernelWaitsAsync(
                this.KernelService.CreateWaitHost(this.Kernel()), due, TimeProvider.System, report, cancellationToken);

        public EmbeddedWorkflowKernelService.EmbeddedPoolKernel Kernel(string suffix = "") =>
            this.KernelService.TryGetPoolKernel(this.Host.PhysicalPool + suffix, out var kernel)
                ? kernel
                : throw new InvalidOperationException("The host has no such pool.");

        /// <summary>
        /// Runs <paramref name="body"/> for each timer of the tenant that fires. <c>fired</c> counts the timers of the
        /// transaction, and <c>total</c> counts them over all transactions. The trigger changes the shape of the schema, and
        /// a host that starts on such a database refuses it, so the page must have its own database.
        /// </summary>
        public Task InstallTimerFaultAsync(string body) => this.database is null
            ? throw new InvalidOperationException("A timer fault needs a page with its own database.")
            : this.Host.ExecuteEffectFixtureSqlAsync(
            $"""
            CREATE SCHEMA IF NOT EXISTS {this.schema}doc;
            CREATE SEQUENCE {this.schema}doc.fired_total;
            CREATE FUNCTION {this.schema}doc.timer_fault() RETURNS trigger LANGUAGE plpgsql AS $fault$
            DECLARE
                fired integer := COALESCE(NULLIF(current_setting('bifrost_test.fired', true), ''), '0')::integer + 1;
                total bigint := nextval('{this.schema}doc.fired_total');
            BEGIN
                PERFORM set_config('bifrost_test.fired', fired::text, true);
                {body}
                RETURN NEW;
            END $fault$;
            CREATE TRIGGER {this.schema}_fault BEFORE UPDATE ON bifrost_server.workflow_timer FOR EACH ROW
                WHEN (NEW.tenant = '{this.Tenant}' AND NEW.status = 'Fired' AND OLD.status = 'Pending') EXECUTE FUNCTION {this.schema}doc.timer_fault();
            """);

        public Task RemoveTimerFaultAsync() => this.Host.ExecuteEffectFixtureSqlAsync(
            $"DROP TRIGGER IF EXISTS {this.schema}_fault ON bifrost_server.workflow_timer");

        public async Task<long> CountTimersAsync(string status) => (long)(await this.Host.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_server.workflow_timer WHERE tenant = $1 AND status = $2", this.Tenant, status))!;

        /// <summary>Counts the timers that fired before the claim of 30 seconds that started when they became due could end.</summary>
        public async Task<long> CountTimersOfFirstClaimAsync() => (long)(await this.Host.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_server.workflow_timer WHERE tenant = $1 AND status = 'Fired' AND resolved_at < due_at + interval '30 seconds'",
            this.Tenant))!;

        /// <summary>Counts the clock samples of the calls that resolved the timers. The function reads its clock one time in a call.</summary>
        public async Task<long> DistinctCallsAsync() => (long)(await this.Host.ExecuteEffectFixtureSqlAsync(
            """
            SELECT count(DISTINCT at) FROM (
                SELECT resolved_at AS at FROM bifrost_server.workflow_timer WHERE tenant = $1 AND status = 'Fired'
                UNION ALL SELECT resolved_at FROM bifrost_server.workflow_signal_cursor WHERE tenant = $1 AND status = 'TimedOut'
                UNION ALL SELECT decided_at FROM bifrost_server.workflow_approval WHERE tenant = $1 AND status = 'TimedOut') AS resolved
            """,
            this.Tenant))!;

        /// <summary>
        /// Waits for the end of each run. The limit is far below the 30 seconds of a claim, so a run that waits for a second
        /// claim fails here.
        /// </summary>
        public async Task WaitForEndAsync(IReadOnlyList<WorkflowRunIdentity> runs)
        {
            foreach (var run in runs)
            {
                _ = await this.Host.WaitForAsync("the end of " + run.Scope, async () =>
                    await this.Host.ReadRunOrKernelAsync(run) is { TerminalOutcome: EdgeKind.Success } document ? document.Id : null);
            }
        }

        public async Task AssertEachRunWorkedOnceAsync(IReadOnlyList<WorkflowRunIdentity> runs)
        {
            foreach (var run in runs)
            {
                await Assert.That((await this.Host.ReadRunOrKernelAsync(run))!.State.GetInt32()).IsEqualTo(Input * 2);
            }

            await Assert.That(this.works.Count).IsEqualTo(runs.Count);
            await this.AssertNoPlaceIsHeldAsync();
        }

        /// <summary>Waits until no place is held. A sweep of the host can hold free places for a moment; a lost place never comes back.</summary>
        public async Task AssertNoPlaceIsHeldAsync()
        {
            foreach (string suffix in new[] { string.Empty, "-late" })
            {
                var tracker = this.Kernel(suffix).SlotTracker;
                await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                    async token => tracker.InFlight == 0
                        && await ReadPoolActiveCountAsync(this.Host.Database, this.Host.PhysicalPool + suffix, token) == 0,
                    TestTiming.Deadline(TimeSpan.FromSeconds(10)));
            }
        }

        public async ValueTask DisposeAsync()
        {
            await this.Host.DisposeAsync();
            if (this.database is null)
            {
                await DropCarrierSchemasAsync(this.schema);
            }
            else
            {
                await this.database.DisposeAsync();
            }
        }

        private static CompiledService Program()
        {
            var builder = Service.Create("kernel-timed-page");
            var number = new Schema<int>(Schema);
            var pool = builder.Pool("logical");
            var job = builder.Job("execute", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("durable.execute");
            var late = builder.Job("late", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("durable.late");
            var hour = TimeSpan.FromHours(1);
            builder.Workflow("nap-then-work", 1, number).Sleep("nap", hour, "work").Dispatch("work", job, Work);
            builder.Workflow("nap-then-late", 1, number).Sleep("nap", hour, "work").Dispatch("work", late, Work);
            builder.Workflow("signal-then-work", 1, number)
                .Signal("wait-sig", "sig.go", number, "sig.apply", ApplySignalDelta, signaled: "signaled", timedOut: "work", policy: policy => policy.Timeout(hour))
                .End("signaled")
                .Dispatch("work", job, Work);
            builder.Workflow("approval-then-work", 1, number)
                .Approval("gate", WaitProtocolGrant, "approved", "work", policy => policy.Timeout(hour))
                .End("approved")
                .Dispatch("work", job, Work);
            AddParentWakeWorkflows(builder, number, job, hour, Work);
            var compiled = ServiceCompiler.Compile(builder.Build());
            return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));

            static void Work(DispatchBuilder<int, int, int> dispatch) => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce);
        }
    }

    private static async Task WaitForQueueKindAsync(
        NpgsqlDataSource source,
        string tenant,
        WorkflowStartReceipt receipt,
        short expectedQueueKind,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var conn = connScope.Connection;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                await using var cmd = new NpgsqlCommand(
                    """
                    SELECT count(*)
                    FROM bifrost_server.workflow_queue
                    WHERE tenant = $1
                      AND workflow_name = $2
                      AND workflow_version = $3
                      AND scope = $4
                      AND queue_kind = $5
                    """,
                    conn);
                PgParamBuilder.For(cmd.Parameters)
                    .Text(tenant)
                    .Text(receipt.Workflow)
                    .Int(receipt.Version)
                    .Text(receipt.Scope)
                    .SmallInt(expectedQueueKind);
                return (long)(await cmd.ExecuteScalarAsync(token))! > 0;
            },
            TimeSpan.FromMinutes(1),
            ct);
    }

    private static async Task<TimedRetrySlotArmObservation> RunTimedRetrySlotReleaseArmAsync(
        bool imperative,
        DateTimeOffset deadline,
        bool useWorkflowKernel,
        CancellationToken ct)
    {
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-timed-slot";
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var handle = imperative
            ? KernelTimedWaitCatalog.Workflows.ImperativeTimedRetryV1
            : KernelTimedWaitCatalog.Workflows.FluentTimedRetryV1;
        int firstAttempts = 0;
        int firstMemoExecutions = 0;
        int parkedAttemptCount = 0;
        var firstFailedAttempt1 = new TaskCompletionSource<Guid>(TaskCreationOptions.RunContinuationsAsynchronously);
        WorkflowStartResult<KernelTimedWaitOrder>.Accepted? secondRun = null;
        bool secondCompletedBeforeRetry = false;
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "producer" };
        var jobKey = new JobKeyV1("kernel-timed-wait-proof", "execute", 1);

        async ValueTask<int> ExecuteWithBackoffAsync(IServiceProvider services, int input, JobAttemptContext ctx, CancellationToken token)
        {
            if (input != 100)
            {
                return input + 5;
            }

            int memoVal = await ctx.RunAsync(
                "timed-memo",
                FixtureFairnessJson.Default.Int32,
                _ =>
                {
                    Interlocked.Increment(ref firstMemoExecutions);
                    return ValueTask.FromResult(input + 25);
                },
                schemaId: Schema,
                cancellationToken: token);

            int att = Interlocked.Increment(ref firstAttempts);
            if (att == 1)
            {
                firstFailedAttempt1.TrySetResult(ctx.WorkId);
                throw new InvalidOperationException("timed-backoff-once");
            }

            secondCompletedBeforeRetry = Volatile.Read(ref secondRun) is { } observed &&
                (await observed.Run.GetSnapshotAsync(token)).Completion is WorkflowCompletion<KernelTimedWaitOrder>.Succeeded;
            return memoVal;
        }

        try
        {
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
            using var host = BuildKernelTimedWaitHost(
                source,
                prefix,
                tenant,
                useWorkflowKernel,
                perTenantLimit: 1,
                ExecuteWithBackoffAsync);

            await EnsureWorkflowStorageAsync(host.Services, ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();

            string armTag = Guid.NewGuid().ToString("N");
            var firstStarted = (WorkflowStartResult<KernelTimedWaitOrder>.Accepted)await client.StartAsync(
                handle,
                new KernelTimedWaitOrder(99, deadline),
                "timed-first-" + armTag,
                ct);
            Guid firstWorkId = await firstFailedAttempt1.Task.WaitAsync(ct);

            if (useWorkflowKernel)
            {
                await WaitForQueueKindAsync(source, tenant, firstStarted.Receipt, expectedQueueKind: 1, ct);
                var historySvc = scope.ServiceProvider.GetRequiredService<IRemoteJobAttemptHistory>();
                var parkedPage = (await historySvc.FindAttemptHistoryAsync(principal, jobKey, firstWorkId, 0, 20, ct))!;
                parkedAttemptCount = parkedPage.Entries.Count();
            }

            var secondStarted = (WorkflowStartResult<KernelTimedWaitOrder>.Accepted)await client.StartAsync(
                handle,
                new KernelTimedWaitOrder(200, deadline),
                "timed-second-" + armTag,
                ct);
            Volatile.Write(ref secondRun, secondStarted);
            var secondCompletion = await secondStarted.Run.WaitForCompletionAsync(ct);

            var firstCompletion = await firstStarted.Run.WaitForCompletionAsync(ct);
            var firstSnapshot = await firstStarted.Run.GetSnapshotAsync(ct);

            int settledAttemptCount = 0;
            if (useWorkflowKernel)
            {
                Guid settledWorkId = await ResolveSettledKernelWorkIdAsync(source, tenant, firstStarted.Receipt, ct);
                var historySvc = scope.ServiceProvider.GetRequiredService<IRemoteJobAttemptHistory>();
                var settledPage = (await historySvc.FindAttemptHistoryAsync(principal, jobKey, settledWorkId, 0, 20, ct))!;
                settledAttemptCount = settledPage.Entries.Count();
            }

            var (_, _, _, martenDocs, intentRows) =
                await InspectRunStorageAsync(host, source, prefix, tenant, firstStarted.Receipt, useWorkflowKernel, ct);

            await host.StopAsync(ct);

            return new TimedRetrySlotArmObservation(
                firstCompletion,
                firstSnapshot,
                secondCompletion,
                secondCompletedBeforeRetry,
                firstAttempts,
                firstMemoExecutions,
                parkedAttemptCount,
                settledAttemptCount,
                martenDocs,
                intentRows);
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
        }
    }

    private static async Task<SleepWorkflowArmObservation> RunSleepWorkflowParityArmAsync(
        bool imperative,
        DateTimeOffset deadline,
        bool useWorkflowKernel,
        CancellationToken ct)
    {
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-sleep-parity";
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var handle = imperative
            ? KernelTimedWaitCatalog.Workflows.ImperativeSleepV1
            : KernelTimedWaitCatalog.Workflows.FluentSleepV1;
        int computeInvocations = 0;

        try
        {
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
            using var host = BuildKernelTimedWaitHost(
                source,
                prefix,
                tenant,
                useWorkflowKernel,
                perTenantLimit: 4,
                (_, input, _, _) =>
                {
                    Interlocked.Increment(ref computeInvocations);
                    return ValueTask.FromResult(input + 40);
                });

            await EnsureWorkflowStorageAsync(host.Services, ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();

            var started = (WorkflowStartResult<KernelTimedWaitOrder>.Accepted)await client.StartAsync(
                handle,
                new KernelTimedWaitOrder(10, deadline, CooldownMs: 70),
                "sleep-arm-" + Guid.NewGuid().ToString("N"),
                ct);
            var completion = await started.Run.WaitForCompletionAsync(ct);
            var snapshot = await started.Run.GetSnapshotAsync(ct);

            var (terminalOutcome, _, _, martenDocs, intentRows) =
                await InspectRunStorageAsync(host, source, prefix, tenant, started.Receipt, useWorkflowKernel, ct);

            await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
            var conn = connScope.Connection;
            await using var queueCmd = new NpgsqlCommand(
                "SELECT count(*) FROM bifrost_server.workflow_queue WHERE pool = $1",
                conn);
            PgParamBuilder.For(queueCmd.Parameters).Text(prefix);
            long remainingQueueRows = (long)(await queueCmd.ExecuteScalarAsync(ct))!;

            await host.StopAsync(ct);

            return new SleepWorkflowArmObservation(
                completion,
                snapshot,
                terminalOutcome,
                computeInvocations,
                martenDocs,
                intentRows,
                remainingQueueRows);
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
        }
    }

    private static IHost BuildKernelTimedWaitHost(
        NpgsqlDataSource source,
        string prefix,
        string tenant,
        bool useWorkflowKernel,
        int perTenantLimit,
        Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> handler)
    {
        var service = KernelTimedWaitCatalog.CompiledService;
        var serializers = JsonSerializerOptions.Web;
        var deployment = new WorkflowDeployment
        {
            Bindings = new KernelTimedWaitCatalogContinuationBindings(serializers).Activate(service.Coordinator, Digest(Schema)),
            Workers = Deployment(service).Workers,
            Settings = JsonSerializer.SerializeToElement(new { }),
            Capabilities = [],
        };
        var routes = new DurableDispatchRoutes(
            [service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(
                service.Digest,
                job.Key,
                prefix,
                new() { Pool = Math.Max(4, perTenantLimit), PerTenant = perTenantLimit })
            {
                Pending = new() { Pool = 32, PerTenant = 16 },
            })]);

        return Host.CreateDefaultBuilder()
            .ConfigureLogging(logging => logging.ClearProviders())
            .UseWolverine(options =>
            {
                var schemas = AcquirePooledWolverineSchemas(options.Services, source, prefix);
                options.Services.AddSingleton<IDurableWorkflowStartPolicy, KernelTestAllowAllStartPolicy>();
                options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
                options.Services.AddSingleton<IDurableResultReader>(new FixtureBindings(service.Coordinator));
                options.Services.AddSingleton<IRemoteWorkflowVisitAccess>(new RemoteVisitAccess());
                options.Services.AddBifrostDurableRemoteJobAdmission();
                options.Services.AddWorkflowHistory();
                options.Services.AddSingleton<IWorkerEffectPlan>(new FixtureRerunEffectPlan());
                options.Services.AddBifrostJournalWorkerEffectReconciliation();
                options.Services.AddBifrostEffectReview<FixtureEffectReviewAccess>();
                options.Services.AddBifrostWorkflowEffects(
                    [new(tenant, EffectDestination, TimeSpan.FromMinutes(10), new FixtureEffectVerifier())]);

                options.Services.AddBifrost(service, serializers)
                    .UsePostgres(options, source, schemas)
                    .AddAllRoles<RunGrants>(
                        deployment,
                        routes,
                        NewSupervisorLimits(),
                        new() { Interval = TimeSpan.FromMilliseconds(20), MaxOwned = 8, ScanBatch = 16 })
                    .Bind(KernelTimedWaitCatalog.Jobs.ExecuteV1, handler);
            })
            .Build();
    }

    private sealed record TimedRetrySlotArmObservation(
        WorkflowCompletion<KernelTimedWaitOrder> FirstCompletion,
        WorkflowSnapshot<KernelTimedWaitOrder> FirstSnapshot,
        WorkflowCompletion<KernelTimedWaitOrder> SecondCompletion,
        bool SecondCompletedBeforeFirstRetry,
        int FirstAttempts,
        int FirstMemoExecutions,
        int ParkedAttemptHistoryCount,
        int SettledAttemptHistoryCount,
        int MartenDocumentCount,
        long AllocatorIntentCount);

    private sealed record SleepWorkflowArmObservation(
        WorkflowCompletion<KernelTimedWaitOrder> Completion,
        WorkflowSnapshot<KernelTimedWaitOrder> Snapshot,
        EdgeKind? TerminalOutcome,
        int ComputeInvocations,
        int MartenDocumentCount,
        long AllocatorIntentCount,
        long RemainingQueueRows);
}
