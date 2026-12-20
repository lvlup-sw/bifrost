// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelTimedWaits.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;
using Microsoft.Extensions.DependencyInjection;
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
        Delay("warmup-sleep", TimeSpan.FromMilliseconds(80)),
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
        await workflow.DelayAsync("warmup-sleep", TimeSpan.FromMilliseconds(80));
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
/// <c>bifrost_server.workflow_queue</c> (<c>not_before</c>, <c>queue_kind</c>) with zero side records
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

        var windowedObs = await RunTimedRetrySlotReleaseArmAsync(imperative, deadline, plainPool: false, ct);
        var kernelObs = await RunTimedRetrySlotReleaseArmAsync(imperative, deadline, plainPool: true, ct);

        await Assert.That(kernelObs.FirstCompletion).IsEqualTo(windowedObs.FirstCompletion);
        await Assert.That(kernelObs.FirstSnapshot).IsEqualTo(windowedObs.FirstSnapshot);
        await Assert.That(kernelObs.SecondCompletion).IsEqualTo(windowedObs.SecondCompletion);
        await Assert.That(kernelObs.SecondCompletedBeforeFirstRetry).IsTrue();
        await Assert.That(windowedObs.SecondCompletedBeforeFirstRetry).IsTrue();
        await Assert.That(kernelObs.FirstAttempts).IsEqualTo(2);
        await Assert.That(windowedObs.FirstAttempts).IsEqualTo(2);
        await Assert.That(kernelObs.FirstMemoExecutions).IsEqualTo(1);
        await Assert.That(windowedObs.FirstMemoExecutions).IsEqualTo(1);
        await Assert.That(kernelObs.ParkedAttemptHistoryCount).IsEqualTo(1);
        await Assert.That(kernelObs.SettledAttemptHistoryCount).IsEqualTo(2);
        await Assert.That(kernelObs.SideRecordCount).IsEqualTo(0);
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

        var windowedObs = await RunSleepWorkflowParityArmAsync(imperative, deadline, plainPool: false, ct);
        var kernelObs = await RunSleepWorkflowParityArmAsync(imperative, deadline, plainPool: true, ct);

        await Assert.That(kernelObs.Completion).IsEqualTo(windowedObs.Completion);
        await Assert.That(kernelObs.Snapshot).IsEqualTo(windowedObs.Snapshot);
        await Assert.That(kernelObs.Snapshot.State.Status).IsEqualTo("settled");
        await Assert.That(kernelObs.Snapshot.State.Value).IsEqualTo(58);
        await Assert.That(kernelObs.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(kernelObs.TerminalOutcome).IsEqualTo(windowedObs.TerminalOutcome);
        await Assert.That(kernelObs.ComputeInvocations).IsEqualTo(1);
        await Assert.That(windowedObs.ComputeInvocations).IsEqualTo(1);
        await Assert.That(kernelObs.SideRecordCount).IsEqualTo(0);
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
        Guid cooldownTicket;

        try
        {
            await using var source = new NpgsqlDataSourceBuilder(connectionString).ApplyBifrostDefaults().Build();
            WorkflowStartReceipt receipt;
            WorkflowRunId runId;
            using (var host1 = BuildKernelTimedWaitHost(
                source,
                prefix,
                tenant,
                plainPool: true,
                perTenantLimit: 4,
                (_, input, _, _) =>
                {
                    Interlocked.Increment(ref computeCallsHost1);
                    return ValueTask.FromResult(input + 40);
                }))
            {
                await host1.Services.MigrateBifrostWorkflowStorageAsync(ct);
                await host1.StartAsync(ct);

                await using (var scope = host1.Services.CreateAsyncScope())
                {
                    var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                    var started = (WorkflowStartResult<KernelTimedWaitOrder>.Accepted)await client.StartAsync(
                        KernelTimedWaitCatalog.Workflows.FluentSleepV1,
                        new KernelTimedWaitOrder(10, deadline, CooldownMs: 600_000),
                        "ha-sleep-" + Guid.NewGuid().ToString("N"),
                        ct);
                    receipt = started.Receipt;
                    runId = started.Run.Id;
                }

                await using (var probeConn = await source.OpenConnectionAsync(ct))
                {
                    while (true)
                    {
                        ct.ThrowIfCancellationRequested();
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
                        cmd.Parameters.AddWithValue(tenant);
                        cmd.Parameters.AddWithValue(receipt.Workflow);
                        cmd.Parameters.AddWithValue(receipt.Version);
                        cmd.Parameters.AddWithValue(receipt.Scope);
                        if (await cmd.ExecuteScalarAsync(ct) is Guid ticket)
                        {
                            cooldownTicket = ticket;
                            break;
                        }

                        await Task.Delay(15, ct);
                    }
                }

                await host1.StopAsync(ct);
            }

            await using (var release = source.CreateCommand(
                """
                WITH due AS (
                    UPDATE bifrost_server.workflow_timer SET due_at = clock_timestamp()
                    WHERE timer_id = $3 AND status = 'Pending'
                )
                UPDATE bifrost_server.workflow_queue SET not_before = clock_timestamp()
                WHERE tenant = $1 AND scope = $2 AND invocation_id = $3 AND queue_kind = 2
                  AND not_before > clock_timestamp()
                """))
            {
                release.Parameters.AddWithValue(tenant);
                release.Parameters.AddWithValue(receipt.Scope);
                release.Parameters.AddWithValue(cooldownTicket);
                await Assert.That(await release.ExecuteNonQueryAsync(ct)).IsEqualTo(1);
            }

            using (var host2 = BuildKernelTimedWaitHost(
                source,
                prefix,
                tenant,
                plainPool: true,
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

                var (_, _, _, sideRecords, intentRows) =
                    await InspectRunStorageAsync(source, prefix, tenant, receipt, ct);
                await Assert.That(sideRecords).IsEqualTo(0);
                await Assert.That(intentRows).IsEqualTo(0L);

                await host2.StopAsync(ct);
            }
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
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

        try
        {
            await using var source = new NpgsqlDataSourceBuilder(connectionString).ApplyBifrostDefaults().Build();
            using var host = BuildKernelTimedWaitHost(
                source,
                prefix,
                tenant,
                plainPool: true,
                perTenantLimit: 4,
                (_, input, _, _) =>
                {
                    if (input == 500)
                    {
                        Interlocked.Increment(ref retryCalls);
                        throw new InvalidOperationException("transient-before-cancel");
                    }

                    Interlocked.Increment(ref sleepComputeCalls);
                    return ValueTask.FromResult(input + 1);
                });

            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();

            string runSuffix = Guid.NewGuid().ToString("N");
            var sleepingStart = (WorkflowStartResult<KernelTimedWaitOrder>.Accepted)await client.StartAsync(
                KernelTimedWaitCatalog.Workflows.FluentSleepV1,
                new KernelTimedWaitOrder(10, deadline, CooldownMs: 500),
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

            await using var conn = await source.OpenConnectionAsync(ct);
            await using var queueCountCmd = new NpgsqlCommand(
                """
                SELECT count(*) FROM bifrost_server.workflow_queue
                WHERE tenant = $1 AND ((workflow_name = $2 AND workflow_version = $3 AND scope = $4)
                                    OR (workflow_name = $5 AND workflow_version = $6 AND scope = $7))
                """,
                conn);
            queueCountCmd.Parameters.AddWithValue(tenant);
            foreach (var receipt in new[] { sleepingStart.Receipt, retryStart.Receipt })
            {
                queueCountCmd.Parameters.AddWithValue(receipt.Workflow);
                queueCountCmd.Parameters.AddWithValue(receipt.Version);
                queueCountCmd.Parameters.AddWithValue(receipt.Scope);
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

    private static async Task WaitForQueueKindAsync(
        NpgsqlDataSource source,
        string tenant,
        WorkflowStartReceipt receipt,
        short expectedQueueKind,
        CancellationToken ct)
    {
        await using var conn = await source.OpenConnectionAsync(ct);
        while (true)
        {
            ct.ThrowIfCancellationRequested();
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
            cmd.Parameters.AddWithValue(tenant);
            cmd.Parameters.AddWithValue(receipt.Workflow);
            cmd.Parameters.AddWithValue(receipt.Version);
            cmd.Parameters.AddWithValue(receipt.Scope);
            cmd.Parameters.AddWithValue(expectedQueueKind);
            if ((long)(await cmd.ExecuteScalarAsync(ct))! > 0)
            {
                return;
            }

            await Task.Delay(10, ct);
        }
    }

    private static async Task<TimedRetrySlotArmObservation> RunTimedRetrySlotReleaseArmAsync(
        bool imperative,
        DateTimeOffset deadline,
        bool plainPool,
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

        try
        {
            await using var source = new NpgsqlDataSourceBuilder(connectionString).ApplyBifrostDefaults().Build();
            using var host = BuildKernelTimedWaitHost(
                source,
                prefix,
                tenant,
                plainPool,
                perTenantLimit: 1,
                async (_, input, ctx, token) =>
                {
                    if (input == 100)
                    {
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

                    return input + 5;
                });

            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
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
            {
                if (plainPool)
                {
                    await WaitForQueueKindAsync(source, tenant, firstStarted.Receipt, expectedQueueKind: 1, ct);
                }
                else
                {
                    await using var parked = source.CreateCommand(
                        """
                        SELECT EXISTS (SELECT 1 FROM bifrost_allocation.intent
                            WHERE tenant=$1 AND work_id=$2 AND scope=$3 AND lease_id IS NULL AND outcome_kind IS NULL
                              AND supervisor_retry_at=external_recheck_at AND supervisor_retry_at>clock_timestamp())
                        """);
                    parked.Parameters.AddWithValue(tenant);
                    parked.Parameters.AddWithValue(firstWorkId);
                    parked.Parameters.AddWithValue(firstStarted.Receipt.Scope);
                    while (await parked.ExecuteScalarAsync(ct) is not true)
                    {
                        await Task.Delay(10, ct);
                    }
                }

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
            {
                Guid settledWorkId = await ResolveSettledKernelWorkIdAsync(source, tenant, firstStarted.Receipt, ct);
                var historySvc = scope.ServiceProvider.GetRequiredService<IRemoteJobAttemptHistory>();
                var settledPage = (await historySvc.FindAttemptHistoryAsync(principal, jobKey, settledWorkId, 0, 20, ct))!;
                settledAttemptCount = settledPage.Entries.Count();
            }

            var (_, _, _, sideRecords, intentRows) =
                await InspectRunStorageAsync(source, prefix, tenant, firstStarted.Receipt, ct);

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
                sideRecords,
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
        bool plainPool,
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
            await using var source = new NpgsqlDataSourceBuilder(connectionString).ApplyBifrostDefaults().Build();
            using var host = BuildKernelTimedWaitHost(
                source,
                prefix,
                tenant,
                plainPool,
                perTenantLimit: 4,
                (_, input, _, _) =>
                {
                    Interlocked.Increment(ref computeInvocations);
                    return ValueTask.FromResult(input + 40);
                });

            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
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

            var (terminalOutcome, _, _, sideRecords, intentRows) =
                await InspectRunStorageAsync(source, prefix, tenant, started.Receipt, ct);

            await using var conn = await source.OpenConnectionAsync(ct);
            await using var queueCmd = new NpgsqlCommand(
                "SELECT count(*) FROM bifrost_server.workflow_queue WHERE pool = $1",
                conn);
            queueCmd.Parameters.AddWithValue(prefix);
            long remainingQueueRows = (long)(await queueCmd.ExecuteScalarAsync(ct))!;

            await host.StopAsync(ct);

            return new SleepWorkflowArmObservation(
                completion,
                snapshot,
                terminalOutcome,
                computeInvocations,
                sideRecords,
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
        bool plainPool,
        int perTenantLimit,
        Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> handler)
    {
        var service = KernelTimedWaitCatalog.CompiledService;
        var serializers = JsonSerializerOptions.Web;
        var schemas = new DurableWorkflowSchemas
        {
            Documents = prefix + "doc",
            Messages = prefix + "msg",
            Queues = prefix + "queue",
        };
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
                new() { Pool = Math.Max(4, perTenantLimit), PerTenant = perTenantLimit, MaximumAdmissionWindow = plainPool ? null : TimeSpan.FromHours(1) })
            {
                Pending = new() { Pool = 32, PerTenant = 16 },
            })]);

        return Host.CreateDefaultBuilder()
            .ConfigureLogging(logging => logging.ClearProviders())
            .UseWolverine(options =>
            {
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
        int SideRecordCount,
        long AllocatorIntentCount);

    private sealed record SleepWorkflowArmObservation(
        WorkflowCompletion<KernelTimedWaitOrder> Completion,
        WorkflowSnapshot<KernelTimedWaitOrder> Snapshot,
        EdgeKind? TerminalOutcome,
        int ComputeInvocations,
        int SideRecordCount,
        long AllocatorIntentCount,
        long RemainingQueueRows);
}
