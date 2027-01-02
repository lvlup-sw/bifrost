// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelMultiPoolAndControl.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow;
using Bifrost.Execution.Continuation;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;
using Bifrost.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using System.Text.Json;
using Wolverine;

#pragma warning disable BF113 // Test workflows intentionally exercise multi-pool and zero-dispatch kernel topologies.
namespace Bifrost.Durable.Tests;
internal sealed record KernelMultiPoolOrder(
    int Value,
    DateTimeOffset Deadline,
    string Status = "new",
    string? CancelReason = null);

[Service("kernel-multipool-proof")]
[IncludesWorkflow<FluentThreePoolWorkflow>]
[IncludesWorkflow<ImperativeThreePoolWorkflow>]
[IncludesWorkflow<FluentCancelCleanupWorkflow>]
internal static partial class KernelMultiPoolCatalog
{
    public static Pool IngestPool { get; } = new("ingest-pool");

    public static Pool ComputePool { get; } = new("compute-pool");

    public static Pool SettlePool { get; } = new("settle-pool");

    public static Job<int, int> Ingest { get; } = new("ingest", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "durable.value",
        Pool = IngestPool,
        HandlerKey = "multipool.ingest",
        Recovery = JobRecovery.Idempotent,
    };

    public static Job<int, int> Compute { get; } = new("compute", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "durable.value",
        Pool = ComputePool,
        HandlerKey = "multipool.compute",
        Recovery = JobRecovery.Idempotent,
    };

    public static Job<int, int> Settle { get; } = new("settle", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "durable.value",
        Pool = SettlePool,
        HandlerKey = "multipool.settle",
        Recovery = JobRecovery.Idempotent,
    };
}

[Workflow("fluent-three-pool", 1, "kernel.multipool.order.v1")]
internal sealed class FluentThreePoolWorkflow : Workflow<KernelMultiPoolOrder>
{
    public override WorkflowPlan<KernelMultiPoolOrder> Flow =>
    [
        Step("prepare", static s => s with { Value = s.Value + 1, Status = "prepared" }),
        Dispatch(
            "ingest-step",
            KernelMultiPoolCatalog.Ingest,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "ingested" },
            onFailure: static (s, _) => s with { Status = "ingest-failed" },
            ifFailed: Finish("ingest-fail")),
        Dispatch(
            "compute-step",
            KernelMultiPoolCatalog.Compute,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "computed" },
            onFailure: static (s, _) => s with { Status = "compute-failed" },
            ifFailed: Finish("compute-fail")),
        Delay("cross-pool-sleep", TimeSpan.FromMilliseconds(50)),
        Dispatch(
            "settle-step",
            KernelMultiPoolCatalog.Settle,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "settled" },
            onFailure: static (s, _) => s with { Status = "settle-failed" },
            ifFailed: Finish("settle-fail")),
        Finish("done"),
    ];
}

internal sealed class ImperativeThreePoolWorkflow : IWorkflow<KernelMultiPoolOrder>
{
    [DurableBody("imperative-three-pool", 1, "kernel.multipool.order.v1")]
    private static async WorkflowTask<KernelMultiPoolOrder> ExecuteAsync(
        WorkflowContext<KernelMultiPoolOrder> workflow,
        KernelMultiPoolOrder state)
    {
        state = workflow.Step("prepare", state with { Value = state.Value + 1, Status = "prepared" });
        var ingestOut = await workflow.DispatchOutcomeAsync(
            "ingest-step",
            KernelMultiPoolCatalog.Ingest,
            state.Value,
            state.Deadline);
        switch (ingestOut)
        {
            case DispatchOutcome<int>.Succeeded ok:
                state = state with { Value = ok.Result, Status = "ingested" };
                break;
            case DispatchOutcome<int>.Failed:
                return workflow.Finish("ingest-fail", state with { Status = "ingest-failed" });
        }

        var computeOut = await workflow.DispatchOutcomeAsync(
            "compute-step",
            KernelMultiPoolCatalog.Compute,
            state.Value,
            state.Deadline);
        switch (computeOut)
        {
            case DispatchOutcome<int>.Succeeded ok:
                state = state with { Value = ok.Result, Status = "computed" };
                break;
            case DispatchOutcome<int>.Failed:
                return workflow.Finish("compute-fail", state with { Status = "compute-failed" });
        }

        await workflow.DelayAsync("cross-pool-sleep", TimeSpan.FromMilliseconds(50));
        var settleOut = await workflow.DispatchOutcomeAsync(
            "settle-step",
            KernelMultiPoolCatalog.Settle,
            state.Value,
            state.Deadline);
        switch (settleOut)
        {
            case DispatchOutcome<int>.Succeeded ok:
                state = state with { Value = ok.Result, Status = "settled" };
                break;
            case DispatchOutcome<int>.Failed:
                return workflow.Finish("settle-fail", state with { Status = "settle-failed" });
        }

        return workflow.Finish("done", state);
    }
}

[Workflow("fluent-cancel-cleanup", 1, "kernel.multipool.order.v1")]
internal sealed class FluentCancelCleanupWorkflow : Workflow<KernelMultiPoolOrder>
{
    public override WorkflowPlan<KernelMultiPoolOrder> Flow =>
    [
        Dispatch(
            "primary-ingest",
            KernelMultiPoolCatalog.Ingest,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "ingested" },
            onFailure: static (s, _) => s with { Status = "failed" },
            onCancelled: static (s, c) => s with { Status = "cancelling", CancelReason = c.Reason },
            ifFailed: Finish("fail-end"),
            ifCancelled: "cleanup-step"),
        Finish("normal-end"),
        Step("cleanup-step", static s => s with { Value = s.Value + 500, Status = "cleanup-prepared" }),
        Dispatch(
            "cleanup-settle",
            KernelMultiPoolCatalog.Settle,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "cleaned-up" },
            onFailure: static (s, _) => s with { Status = "cleanup-failed" },
            ifFailed: Finish("cleanup-fail")),
        Finish("cancelled-cleaned-end"),
    ];
}

[Service("kernel-zero-dispatch-proof")]
[IncludesWorkflow<FluentZeroDispatchWorkflow>]
[IncludesWorkflow<ImperativeZeroDispatchWorkflow>]
internal static partial class KernelZeroDispatchCatalog
{
}

[Workflow("fluent-zero-dispatch", 1, "kernel.multipool.order.v1")]
internal sealed class FluentZeroDispatchWorkflow : Workflow<KernelMultiPoolOrder>
{
    public override WorkflowPlan<KernelMultiPoolOrder> Flow =>
    [
        Step("seed", static s => s with { Value = s.Value + 10, Status = "seeded" }),
        Delay("pause", TimeSpan.FromMilliseconds(50)),
        Switch(
            "classify",
            [
                When(
                    "high",
                    static s => s.Value >= 50,
                    [Step("high-adjust", static s => s with { Value = s.Value * 2, Status = "high-done" })]),
            ],
            otherwise: [Step("low-adjust", static s => s with { Value = s.Value + 7, Status = "low-done" })]),
        Finish("zero-dispatch-settled"),
    ];
}

internal sealed class ImperativeZeroDispatchWorkflow : IWorkflow<KernelMultiPoolOrder>
{
    [DurableBody("imperative-zero-dispatch", 1, "kernel.multipool.order.v1")]
    private static async WorkflowTask<KernelMultiPoolOrder> ExecuteAsync(
        WorkflowContext<KernelMultiPoolOrder> workflow,
        KernelMultiPoolOrder state)
    {
        state = workflow.Step("seed", state with { Value = state.Value + 10, Status = "seeded" });
        await workflow.DelayAsync("pause", TimeSpan.FromMilliseconds(50));
        if (workflow.Decide("classify", state.Value >= 50))
        {
            state = workflow.Step("high-adjust", state with { Value = state.Value * 2, Status = "high-done" });
        }
        else
        {
            state = workflow.Step("low-adjust", state with { Value = state.Value + 7, Status = "low-done" });
        }

        return workflow.Finish("zero-dispatch-settled", state);
    }
}

#pragma warning restore BF113

/// <summary>
/// Differential parity and slot-accounting suite for v4.2.0 Layer 2 (#593): cross-pool kernel handoffs
/// across distinct pools and work classes, zero-dispatch control-lane workflows on catalogs with zero jobs,
/// and non-success <c>EdgeKind.Cancelled</c> cleanup continuations via <see cref="IRemoteJobWorkStop"/>.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task KernelThreePoolPipelineEnforcesPerPoolTenantCapsReleasesSourceSlotsAndMatchesParity(bool imperative)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        var peer = await RunThreePoolPipelineArmAsync(!imperative, deadline, useWorkflowKernel: true, ct);
        var kernelObs = await RunThreePoolPipelineArmAsync(imperative, deadline, useWorkflowKernel: true, ct);

        await Assert.That(kernelObs.FirstCompletion).IsEqualTo(peer.FirstCompletion);
        await Assert.That(kernelObs.FirstSnapshot).IsEqualTo(peer.FirstSnapshot);
        await Assert.That(kernelObs.SecondCompletion).IsEqualTo(peer.SecondCompletion);
        await Assert.That(kernelObs.SecondSnapshot).IsEqualTo(peer.SecondSnapshot);
        await Assert.That(kernelObs.FirstSnapshot.State.Value).IsEqualTo(1111);
        await Assert.That(kernelObs.SecondSnapshot.State.Value).IsEqualTo(1211);
        await Assert.That(kernelObs.IngestActiveWhileSecondQueuedOnCompute).IsEqualTo(0);
        await Assert.That(kernelObs.ComputeQueuedWhileBlocked).IsEqualTo(1L);
        await Assert.That(kernelObs.TotalRemainingActiveAfterSettle).IsEqualTo(0L);
        await Assert.That(kernelObs.TotalRemainingQueueAfterSettle).IsEqualTo(0L);
        await Assert.That(kernelObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelObs.AllocatorIntentCount).IsEqualTo(0L);
    }

    [Test]
    [Arguments(false, 15)]
    [Arguments(false, 45)]
    [Arguments(true, 15)]
    [Arguments(true, 45)]
    public async Task KernelZeroDispatchCatalogExecutesReducerSleepBranchWorkflowWithZeroDocuments(
        bool imperative,
        int initialValue)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        var kernelObs = await RunZeroDispatchArmAsync(imperative, initialValue, deadline, useWorkflowKernel: true, ct);

        int expectedValue = initialValue == 45 ? 110 : 32;
        string expectedStatus = initialValue == 45 ? "high-done" : "low-done";
        await Assert.That(kernelObs.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(kernelObs.Snapshot.State.Value).IsEqualTo(expectedValue);
        await Assert.That(kernelObs.Snapshot.State.Status).IsEqualTo(expectedStatus);
        await Assert.That(kernelObs.Completion).IsEqualTo(new WorkflowCompletion<KernelMultiPoolOrder>.Succeeded(kernelObs.Snapshot.State));
        await Assert.That(kernelObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelObs.AllocatorIntentCount).IsEqualTo(0L);
    }

    [Test]
    public async Task KernelWorkStopRoutesThroughOnCancelledCleanupStepsAndCrossPoolSettleWithZeroDocuments()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        var kernelObs = await RunCancelCleanupArmAsync(deadline, useWorkflowKernel: true, ct);

        await Assert.That(kernelObs.Snapshot.State.Status).IsEqualTo("cleaned-up");
        await Assert.That(kernelObs.Snapshot.State.Value).IsEqualTo(1525);
        await Assert.That(kernelObs.Snapshot.State.CancelReason)
            .IsEqualTo("An authorized stop withdrew work before its first worker launch.");
        await Assert.That(kernelObs.AuditDecisionReason).IsEqualTo("stop-and-cleanup");
        await Assert.That(kernelObs.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(kernelObs.ReplayStopStatus).IsEqualTo(RemoteJobWorkStopStatus.Recorded);
        await Assert.That(kernelObs.CleanupSettleCalls).IsEqualTo(1);
        await Assert.That(kernelObs.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelObs.AllocatorIntentCount).IsEqualTo(0L);
        await Assert.That(kernelObs.TotalRemainingActiveAfterSettle).IsEqualTo(0L);
    }

    private static async Task<ThreePoolArmObservation> RunThreePoolPipelineArmAsync(
        bool imperative,
        DateTimeOffset deadline,
        bool useWorkflowKernel,
        CancellationToken ct)
    {
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-multipool";
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string poolA = prefix + "-ingest";
        string poolB = prefix + "-compute";
        string poolC = prefix + "-settle";
        var handle = imperative
            ? KernelMultiPoolCatalog.Workflows.ImperativeThreePoolV1
            : KernelMultiPoolCatalog.Workflows.FluentThreePoolV1;

        var firstEnteredCompute = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirstCompute = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondFinishedIngest = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        try
        {
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
            using var host = BuildMultiPoolHost(
                source,
                prefix,
                poolA,
                poolB,
                poolC,
                tenant,
                useWorkflowKernel,
                computePerTenantLimit: 1,
                ingestHandler: (_, input, _, _) =>
                {
                    return ResolveTrySetResult(secondFinishedIngest, input);
                },
                computeHandler: async (_, input, _, token) =>
                {
                    return await TrySetResultAsync(firstEnteredCompute, releaseFirstCompute, input, token);
                },
                settleHandler: (_, input, _, _) => ValueTask.FromResult(input + 900));

            await EnsureWorkflowStorageAsync(host.Services, ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            string armTag = Guid.NewGuid().ToString("N");

            var firstStart = (WorkflowStartResult<KernelMultiPoolOrder>.Accepted)await client.StartAsync(
                handle,
                new KernelMultiPoolOrder(100, deadline),
                "three-pool-1-" + armTag,
                ct);
            await firstEnteredCompute.Task.WaitAsync(ct);

            var secondStart = (WorkflowStartResult<KernelMultiPoolOrder>.Accepted)await client.StartAsync(
                handle,
                new KernelMultiPoolOrder(200, deadline),
                "three-pool-2-" + armTag,
                ct);
            await secondFinishedIngest.Task.WaitAsync(ct);

            int ingestActiveWhileBlocked = 0;
            long computeQueuedWhileBlocked = 0;
            if (useWorkflowKernel)
            {
                computeQueuedWhileBlocked = await WaitForPoolQueueRowCountAsync(source, poolB, expectedMin: 1, ct);
                ingestActiveWhileBlocked = await ReadPoolActiveCountAsync(source, poolA, ct);
            }

            releaseFirstCompute.TrySetResult();

            var firstCompletion = await firstStart.Run.WaitForCompletionAsync(ct);
            var secondCompletion = await secondStart.Run.WaitForCompletionAsync(ct);
            var firstSnapshot = await firstStart.Run.GetSnapshotAsync(ct);
            var secondSnapshot = await secondStart.Run.GetSnapshotAsync(ct);

            var (_, _, _, martenDocs, intentRows) =
                await InspectRunStorageAsync(host, source, prefix, tenant, firstStart.Receipt, useWorkflowKernel, ct);

            long remainingActive =
                await ReadPoolActiveCountAsync(source, poolA, ct) +
                await ReadPoolActiveCountAsync(source, poolB, ct) +
                await ReadPoolActiveCountAsync(source, poolC, ct);
            long remainingQueue = await ReadPoolsQueueCountAsync(source, [poolA, poolB, poolC], ct);

            await host.StopAsync(ct);

            return new ThreePoolArmObservation(
                firstCompletion,
                firstSnapshot,
                secondCompletion,
                secondSnapshot,
                ingestActiveWhileBlocked,
                computeQueuedWhileBlocked,
                remainingActive,
                remainingQueue,
                martenDocs,
                intentRows);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(sourceConnectionString: connectionString, prefix, [poolA, poolB, poolC]);
        }

        static ValueTask<int> ResolveTrySetResult(TaskCompletionSource secondFinishedIngest, int input)
        {
            int next = input + 10;
            if (input >= 200)
            {
                secondFinishedIngest.TrySetResult();
            }

            return ValueTask.FromResult(next);
        }

        static async ValueTask<int> TrySetResultAsync(
            TaskCompletionSource firstEnteredCompute,
            TaskCompletionSource releaseFirstCompute,
            int input,
            CancellationToken token)
        {
            if (input < 200)
            {
                firstEnteredCompute.TrySetResult();
                await releaseFirstCompute.Task.WaitAsync(token);
            }

            return input + 100;
        }
    }

    private static async Task<ZeroDispatchArmObservation> RunZeroDispatchArmAsync(
        bool imperative,
        int initialValue,
        DateTimeOffset deadline,
        bool useWorkflowKernel,
        CancellationToken ct)
    {
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-zero-dispatch";
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var handle = imperative
            ? KernelZeroDispatchCatalog.Workflows.ImperativeZeroDispatchV1
            : KernelZeroDispatchCatalog.Workflows.FluentZeroDispatchV1;

        try
        {
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
            using var host = BuildZeroDispatchHost(source, prefix, tenant, useWorkflowKernel);

            await EnsureWorkflowStorageAsync(host.Services, ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var started = (WorkflowStartResult<KernelMultiPoolOrder>.Accepted)await client.StartAsync(
                handle,
                new KernelMultiPoolOrder(initialValue, deadline),
                "zero-dispatch-" + Guid.NewGuid().ToString("N"),
                ct);

            var completion = await started.Run.WaitForCompletionAsync(ct);
            var snapshot = await started.Run.GetSnapshotAsync(ct);
            var (terminalOutcome, _, _, martenDocs, intentRows) =
                await InspectRunStorageAsync(host, source, prefix, tenant, started.Receipt, useWorkflowKernel, ct);

            await host.StopAsync(ct);

            return new ZeroDispatchArmObservation(
                completion,
                snapshot,
                terminalOutcome,
                martenDocs,
                intentRows);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(
                connectionString,
                prefix,
                ["__kernel_ctrl:" + prefix + "doc"]);
        }
    }

    private static async Task<CancelCleanupArmObservation> RunCancelCleanupArmAsync(
        DateTimeOffset deadline,
        bool useWorkflowKernel,
        CancellationToken ct)
    {
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-cancel-cleanup";
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string poolA = prefix + "-ingest";
        string poolB = prefix + "-compute";
        string poolC = prefix + "-settle";
        var enteredIngest = new TaskCompletionSource<Guid>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseIngest = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int cleanupSettleCalls = 0;

        try
        {
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
            using var host = BuildMultiPoolHost(
                source,
                prefix,
                poolA,
                poolB,
                poolC,
                tenant,
                useWorkflowKernel,
                computePerTenantLimit: 4,
                ingestHandler: async (_, input, ctx, token) =>
                {
                    enteredIngest.TrySetResult(ctx.WorkId);
                    await releaseIngest.Task.WaitAsync(token);
                    return input + 10;
                },
                computeHandler: (_, input, _, _) => ValueTask.FromResult(input + 100),
                settleHandler: (_, input, _, _) =>
                {
                    Interlocked.Increment(ref cleanupSettleCalls);
                    return ValueTask.FromResult(input + 1000);
                },
                superviseFallback: true);

            await EnsureWorkflowStorageAsync(host.Services, ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var workStop = scope.ServiceProvider.GetRequiredService<IRemoteJobWorkStop>();
            var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "producer" };
            var ingestJobKey = new JobKeyV1(
                "kernel-multipool-proof",
                KernelMultiPoolCatalog.Ingest.Key,
                KernelMultiPoolCatalog.Ingest.Version);

            var started = (WorkflowStartResult<KernelMultiPoolOrder>.Accepted)await client.StartAsync(
                KernelMultiPoolCatalog.Workflows.FluentCancelCleanupV1,
                new KernelMultiPoolOrder(25, deadline),
                "cancel-cleanup-" + Guid.NewGuid().ToString("N"),
                ct);
            Guid activeWorkId;
            if (useWorkflowKernel)
            {
                activeWorkId = await enteredIngest.Task.WaitAsync(ct);
            }
            else
            {
                await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
                var conn = connScope.Connection;
                await using var findWorkCmd = new NpgsqlCommand(
                    "SELECT work_id FROM bifrost_allocation.intent WHERE tenant = $1 AND scope = $2 AND work_id IS NOT NULL LIMIT 1",
                    conn);
                PgParamBuilder.For(findWorkCmd.Parameters)
                    .Text(tenant)
                    .Text(started.Receipt.Scope);
                activeWorkId = (Guid)(await findWorkCmd.ExecuteScalarAsync(ct))!;
            }

            Guid stopDecisionId = Guid.CreateVersion7();
            var stopRes = await workStop.RequestStopAsync(
                principal,
                ingestJobKey,
                activeWorkId,
                stopDecisionId,
                "stop-and-cleanup",
                ct);
            await Assert.That(stopRes.Status).IsEqualTo(RemoteJobWorkStopStatus.Recorded);

            var replayStop = await workStop.RequestStopAsync(
                principal,
                ingestJobKey,
                activeWorkId,
                stopDecisionId,
                "stop-and-cleanup",
                ct);

            if (!useWorkflowKernel)
            {
                await host.Services.GetRequiredService<SupervisorPollingService>().StartAsync(ct);
            }

            releaseIngest.TrySetResult();

            var completion = await started.Run.WaitForCompletionAsync(ct);
            var snapshot = await started.Run.GetSnapshotAsync(ct);
            var (terminalOutcome, _, _, martenDocs, intentRows) =
                await InspectRunStorageAsync(host, source, prefix, tenant, started.Receipt, useWorkflowKernel, ct);

            if (!useWorkflowKernel)
            {
                await host.Services.GetRequiredService<SupervisorPollingService>().StopAsync(ct);
            }

            long remainingActive =
                await ReadPoolActiveCountAsync(source, poolA, ct) +
                await ReadPoolActiveCountAsync(source, poolB, ct) +
                await ReadPoolActiveCountAsync(source, poolC, ct);

            await host.StopAsync(ct);

            return new CancelCleanupArmObservation(
                completion,
                snapshot,
                terminalOutcome,
                stopRes.Audit?.DecisionReason,
                replayStop.Status,
                cleanupSettleCalls,
                martenDocs,
                intentRows,
                remainingActive);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(connectionString, prefix, [poolA, poolB, poolC]);
        }
    }

    private static IHost BuildMultiPoolHost(
        NpgsqlDataSource source,
        string prefix,
        string poolA,
        string poolB,
        string poolC,
        string tenant,
        bool useWorkflowKernel,
        int computePerTenantLimit,
        Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> ingestHandler,
        Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> computeHandler,
        Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> settleHandler,
        bool superviseFallback = false)
    {
        var service = KernelMultiPoolCatalog.CompiledService;
        var serializers = JsonSerializerOptions.Web;
        var deployment = new WorkflowDeployment
        {
            Bindings = new KernelMultiPoolCatalogContinuationBindings(serializers).Activate(service.Coordinator, Digest(Schema)),
            Workers = Deployment(service).Workers,
            Settings = JsonSerializer.SerializeToElement(new { }),
            Capabilities = [],
        };
        var routes = new DurableDispatchRoutes(
            [service.Dispatcher],
            [
                new DurableJobRoute(service.Digest, new VersionedKey(KernelMultiPoolCatalog.Ingest.Key, KernelMultiPoolCatalog.Ingest.Version), poolA, new() { Pool = 8, PerTenant = 4 })
                {
                    Pending = new() { Pool = 32, PerTenant = 16 },
                    WorkClass = WorkflowWorkClass.Interactive,
                },
                new DurableJobRoute(service.Digest, new VersionedKey(KernelMultiPoolCatalog.Compute.Key, KernelMultiPoolCatalog.Compute.Version), poolB, new() { Pool = Math.Max(4, computePerTenantLimit), PerTenant = computePerTenantLimit })
                {
                    Pending = new() { Pool = 32, PerTenant = 16 },
                    WorkClass = WorkflowWorkClass.Batch,
                },
                new DurableJobRoute(service.Digest, new VersionedKey(KernelMultiPoolCatalog.Settle.Key, KernelMultiPoolCatalog.Settle.Version), poolC, new() { Pool = 8, PerTenant = 4 })
                {
                    Pending = new() { Pool = 32, PerTenant = 16 },
                },
            ]);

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
                options.Services.AddBifrostDurableWorkStop<KernelTestAllowAllStopAccess>();
                options.Services.AddWorkflowHistory();
                options.Services.AddSingleton<IWorkerEffectPlan>(new FixtureRerunEffectPlan());
                if (!useWorkflowKernel && superviseFallback)
                {
                    options.Services.AddSingleton<IWorkerEffectReconciler>(new SafeToRetryEffectReconciler());
                }
                else
                {
                    options.Services.AddBifrostJournalWorkerEffectReconciliation();
                }

                options.Services.AddBifrostEffectReview<FixtureEffectReviewAccess>();
                options.Services.AddBifrostWorkflowEffects(
                    [new(tenant, EffectDestination, TimeSpan.FromMinutes(10), new FixtureEffectVerifier())]);

                options.Services.AddBifrost(service, serializers)
                    .UsePostgres(options, source, schemas)
                    .AddAllRoles<RunGrants>(
                        deployment,
                        routes,
                        NewSupervisorLimits(),
                        new()
                        {
                            Interval = TimeSpan.FromMilliseconds(20),
                            MaxOwned = 8,
                            ScanBatch = 16,
                        },
                        configure: workflowOptions =>
                        {
                            if (!useWorkflowKernel && superviseFallback)
                            {
                                workflowOptions.BatchDispatch = false;
                            }
                        })
                    .Bind(KernelMultiPoolCatalog.Jobs.IngestV1, ingestHandler)
                    .Bind(KernelMultiPoolCatalog.Jobs.ComputeV1, computeHandler)
                    .Bind(KernelMultiPoolCatalog.Jobs.SettleV1, settleHandler);

                if (useWorkflowKernel || !superviseFallback)
                {
                    return;
                }

                var poller = options.Services.Single(d => d.ImplementationType == typeof(SupervisorPollingService));
                options.Services.Remove(poller);
                options.Services.AddSingleton<SupervisorPollingService>();
            })
            .Build();
    }

    private static IHost BuildZeroDispatchHost(
        NpgsqlDataSource source,
        string prefix,
        string tenant,
        bool useWorkflowKernel)
    {
        _ = useWorkflowKernel;
        var service = KernelZeroDispatchCatalog.CompiledService;
        var serializers = JsonSerializerOptions.Web;
        var deployment = new WorkflowDeployment
        {
            Bindings = new KernelZeroDispatchCatalogContinuationBindings(serializers).Activate(service.Coordinator, Digest(Schema)),
            Workers = Deployment(service).Workers,
            Settings = JsonSerializer.SerializeToElement(new { }),
            Capabilities = [],
        };
        var routes = new DurableDispatchRoutes([service.Dispatcher], []);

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
                options.Services.AddBifrostDurableWorkStop<KernelTestAllowAllStopAccess>();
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
                        new() { Interval = TimeSpan.FromMilliseconds(20), MaxOwned = 8, ScanBatch = 16 });
            })
            .Build();
    }

    private static async Task<long> WaitForPoolQueueRowCountAsync(
        NpgsqlDataSource source,
        string pool,
        int expectedMin,
        CancellationToken ct)
    {
        long found = 0;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                await using var connScope = await WorkflowConnectionScope.OpenAsync(source, token);
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand(
                    "SELECT count(*) FROM bifrost_server.workflow_queue WHERE pool = $1 AND queue_kind = 3",
                    conn);
                PgParamBuilder.For(cmd.Parameters).Text(pool);
                long count = (long)(await cmd.ExecuteScalarAsync(token))!;
                if (count < expectedMin)
                {
                    return false;
                }

                found = count;
                return true;
            },
            TimeSpan.FromMinutes(1),
            ct);
        return found;
    }

    private static async Task<int> ReadPoolActiveCountAsync(
        NpgsqlDataSource source,
        string pool,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            "SELECT COALESCE((SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1), 0)",
            conn);
        PgParamBuilder.For(cmd.Parameters).Text(pool);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct));
    }

    private static async Task<long> ReadPoolsQueueCountAsync(
        NpgsqlDataSource source,
        string[] pools,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_server.workflow_queue WHERE pool = ANY($1::text[])",
            conn);
        PgParamBuilder.For(cmd.Parameters).TextArray(pools);
        return (long)(await cmd.ExecuteScalarAsync(ct))!;
    }

    [Test]
    public async Task ColdPoolCleanupSkipsAnUncreatedStoreButExposesAnIncompleteOne()
    {
        string database = await ManagedRecoveryFixture.CreateDatabaseAsync(ManagedRecoveryFixture.Primary);
        string prefix = "cold" + Guid.NewGuid().ToString("N");
        var document = PgIdentifier.Quote(prefix + "doc");
        try
        {
            await ExecuteAsync(database, $"CREATE SCHEMA {document}");
            await DropMultiPoolRowsAndSchemasAsync(database, prefix, [prefix]);
            await ExecuteAsync(database, $"CREATE SCHEMA {document}");
            await ExecuteAsync(database, "CREATE SCHEMA bifrost_server");
            var damaged = await Assert.ThrowsAsync<PostgresException>(() => DropMultiPoolRowsAndSchemasAsync(database, prefix, [prefix]));
            await Assert.That(damaged?.SqlState).IsEqualTo(PostgresErrorCodes.UndefinedTable);
        }
        finally
        {
            await ManagedRecoveryFixture.DropDatabaseAsync(database);
        }
    }

    /// <summary>
    /// Startup may roll back before creating the workflow store. Remove the fixture's own schemas
    /// on its database, then leave the original startup error visible. If either store schema
    /// exists, missing workflow tables are a cleanup failure and must still surface.
    /// </summary>
    private static async Task DropMultiPoolRowsAndSchemasAsync(
        string sourceConnectionString,
        string prefix,
        string[] extraPools)
    {
        await DropCarrierSchemasAsync(prefix, sourceConnectionString);
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(sourceConnectionString);
        var conn = connScope.Connection;
        await using var absent = new NpgsqlCommand(
            "SELECT to_regnamespace('bifrost_server') IS NULL AND to_regnamespace('bifrost_workflow_history') IS NULL",
            conn);
        if (await absent.ExecuteScalarAsync() is true)
        {
            return;
        }

        await using var cmd = new NpgsqlCommand(
            """
            WITH q AS (
                DELETE FROM bifrost_server.workflow_queue WHERE pool = ANY($1::text[])
            ), s AS (
                DELETE FROM bifrost_server.workflow_slot WHERE pool = ANY($1::text[])
            ), pta AS (
                DELETE FROM bifrost_allocation.pool_tenant_active WHERE pool = ANY($1::text[])
            )
            DELETE FROM bifrost_allocation.pool WHERE pool = ANY($1::text[])
            """,
            conn);
        PgParamBuilder.For(cmd.Parameters).TextArray(extraPools);
        await cmd.ExecuteNonQueryAsync();
    }

    private sealed record ThreePoolArmObservation(
        WorkflowCompletion<KernelMultiPoolOrder> FirstCompletion,
        WorkflowSnapshot<KernelMultiPoolOrder> FirstSnapshot,
        WorkflowCompletion<KernelMultiPoolOrder> SecondCompletion,
        WorkflowSnapshot<KernelMultiPoolOrder> SecondSnapshot,
        int IngestActiveWhileSecondQueuedOnCompute,
        long ComputeQueuedWhileBlocked,
        long TotalRemainingActiveAfterSettle,
        long TotalRemainingQueueAfterSettle,
        int MartenDocumentCount,
        long AllocatorIntentCount);

    private sealed record ZeroDispatchArmObservation(
        WorkflowCompletion<KernelMultiPoolOrder> Completion,
        WorkflowSnapshot<KernelMultiPoolOrder> Snapshot,
        EdgeKind? TerminalOutcome,
        int MartenDocumentCount,
        long AllocatorIntentCount);

    private sealed record CancelCleanupArmObservation(
        WorkflowCompletion<KernelMultiPoolOrder> Completion,
        WorkflowSnapshot<KernelMultiPoolOrder> Snapshot,
        EdgeKind? TerminalOutcome,
        string? AuditDecisionReason,
        RemoteJobWorkStopStatus ReplayStopStatus,
        int CleanupSettleCalls,
        int MartenDocumentCount,
        long AllocatorIntentCount,
        long TotalRemainingActiveAfterSettle);

    private sealed class KernelTestAllowAllStopAccess : IRemoteWorkflowWorkStopAccess
    {
        public ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal,
            DispatchIntent intent,
            Guid decisionId,
            string reason,
            CancellationToken ct) =>
            ValueTask.FromResult(principal.TenantId == intent.Run.Tenant);
    }

    private sealed class SafeToRetryEffectReconciler : IWorkerEffectReconciler
    {
        public ValueTask<WorkerEffectDecision> ReconcileAsync(
            WorkflowTransactionContext context,
            SupervisedClaim claim,
            IsolatedWorkerRequest request,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult(WorkerEffectDecision.SafeToRetry);
    }
}
