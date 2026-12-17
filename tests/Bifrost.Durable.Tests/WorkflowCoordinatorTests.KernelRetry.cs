// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelRetry.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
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
using Marten;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Wolverine;

// These differential catalogs exercise unredirected ReviewRequired suspension alongside explicit failure routing.
#pragma warning disable BF113

namespace Bifrost.Durable.Tests;

internal sealed record KernelRetryOrder(
    int Value,
    DateTimeOffset Deadline,
    bool RecoverOnFailure = false,
    string Status = "new",
    string? FailureReason = null);

[Service("kernel-retry-proof")]
[IncludesWorkflow<FluentRetryWorkflow>]
[IncludesWorkflow<ImperativeRetryWorkflow>]
internal static partial class KernelRetryCatalog
{
    public static Pool RetryPool { get; } = new("retry-pool");

    public static Job<int, int> Execute { get; } = new("execute", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "durable.value",
        Pool = RetryPool,
        HandlerKey = "kernelretry.execute",
        Recovery = JobRecovery.Idempotent,
    };
}

[Workflow("fluent-retry", 1, "kernel.retry.order.v1")]
internal sealed class FluentRetryWorkflow : Workflow<KernelRetryOrder>
{
    public override WorkflowPlan<KernelRetryOrder> Flow =>
    [
        Step("prepare", static s => s with { Value = s.Value + 1, Status = "prepared" }),
        Dispatch(
            "primary",
            KernelRetryCatalog.Execute,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "primary-ok" },
            onFailure: static (s, f) => s with { Status = "primary-failed", FailureReason = f.Detail },
            ifFailed: "recover-gate",
            policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero))),
        Switch(
            "route-after-primary",
            [
                When(
                    "high",
                    static s => s.Value >= 100,
                    [Step("high-bonus", static s => s with { Value = s.Value + 5, Status = "high" })]),
            ],
            otherwise: [Step("low-bonus", static s => s with { Value = s.Value + 2, Status = "low" })]),
        Dispatch(
            "secondary",
            KernelRetryCatalog.Execute,
            static s => s.Value,
            static s => s.Deadline,
            static (s, r) => s with { Value = r, Status = "completed" },
            onFailure: static (s, f) => s with { Status = "secondary-failed", FailureReason = f.Detail },
            ifFailed: Finish("secondary-fail"),
            policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero))),
        Finish("settled"),
        Switch(
            "recover-gate",
            [
                When(
                    "recover",
                    static s => s.RecoverOnFailure,
                    [
                        Step("prepare-recovery", static s => s with { Value = s.Value + 50, Status = "recovering" }),
                        Dispatch(
                            "fallback",
                            KernelRetryCatalog.Execute,
                            static s => s.Value,
                            static s => s.Deadline,
                            static (s, r) => s with { Value = r, Status = "recovered" },
                            onFailure: static (s, f) => s with { Status = "fallback-failed", FailureReason = f.Detail },
                            ifFailed: Finish("fallback-fail"),
                            policy: new(Retry: new RetryPolicy(2, TimeSpan.Zero))),
                        Finish("recovered-end"),
                    ]),
            ],
            otherwise: [Finish("terminal-fail")]),
    ];
}

internal sealed class ImperativeRetryWorkflow : IWorkflow<KernelRetryOrder>
{
    [DurableBody("imperative-retry", 1, "kernel.retry.order.v1")]
    private static async WorkflowTask<KernelRetryOrder> ExecuteAsync(
        WorkflowContext<KernelRetryOrder> workflow,
        KernelRetryOrder state)
    {
        state = workflow.Step("prepare", state with { Value = state.Value + 1, Status = "prepared" });
        var primaryOutcome = await workflow.DispatchOutcomeAsync(
            "primary",
            KernelRetryCatalog.Execute,
            state.Value,
            state.Deadline,
            policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero)));
        switch (primaryOutcome)
        {
            case DispatchOutcome<int>.Succeeded ok:
                state = state with { Value = ok.Result, Status = "primary-ok" };
                break;
            case DispatchOutcome<int>.Failed fail:
                state = state with { Status = "primary-failed", FailureReason = fail.Failure.Detail };
                if (workflow.Decide("recover-gate", state.RecoverOnFailure))
                {
                    state = workflow.Step("prepare-recovery", state with { Value = state.Value + 50, Status = "recovering" });
                    await workflow.DispatchAsync(
                        "fallback",
                        KernelRetryCatalog.Execute,
                        state.Value,
                        state.Deadline,
                        onSuccess: static (s, r) => s with { Value = r, Status = "recovered" },
                        onFailure: static (s, f) => s with { Status = "fallback-failed", FailureReason = f.Detail },
                        policy: new(Retry: new RetryPolicy(2, TimeSpan.Zero)));
                    return workflow.Finish("recovered-end", state);
                }
                else
                {
                    return workflow.Finish("terminal-fail", state);
                }
        }

        if (workflow.Decide("route-after-primary", state.Value >= 100))
        {
            state = workflow.Step("high-bonus", state with { Value = state.Value + 5, Status = "high" });
        }
        else
        {
            state = workflow.Step("low-bonus", state with { Value = state.Value + 2, Status = "low" });
        }

        var secondaryOutcome = await workflow.DispatchOutcomeAsync(
            "secondary",
            KernelRetryCatalog.Execute,
            state.Value,
            state.Deadline,
            policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero)));
        switch (secondaryOutcome)
        {
            case DispatchOutcome<int>.Succeeded ok2:
                state = state with { Value = ok2.Result, Status = "completed" };
                break;
            case DispatchOutcome<int>.Failed fail2:
                return workflow.Finish("secondary-fail", state with { Status = "secondary-failed", FailureReason = fail2.Failure.Detail });
        }

        return workflow.Finish("settled", state);
    }
}

/// <summary>
/// Differential parity suite for issue #575 Stage 1A: zero-backoff bounded retry, <see cref="NonRetryableJobException"/>
/// propagation, <see cref="IWorkerEffectPlan"/> reconciliation parity, crash-recovery attempt ceilings, caller-transaction
/// direct-pool fallback, and non-terminal <c>EdgeKind.Failure</c> continuations across fluent <see cref="Workflow{TState}"/>
/// and imperative <see cref="DurableBodyAttribute"/> workflows on <c>UseWorkflowKernel = false</c> vs. <c>true</c>.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false, 0)]
    [Arguments(false, 1)]
    [Arguments(false, 2)]
    [Arguments(true, 0)]
    [Arguments(true, 1)]
    [Arguments(true, 2)]
    public async Task KernelRetryTransientFailuresSucceedWithDifferentialParityAndMemoReplay(
        bool imperative,
        int transientFailures)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        var docResult = await RunTransientRetryParityArmAsync(imperative, transientFailures, deadline, useWorkflowKernel: false, ct);
        var kernelResult = await RunTransientRetryParityArmAsync(imperative, transientFailures, deadline, useWorkflowKernel: true, ct);

        await Assert.That(kernelResult.Completion).IsEqualTo(docResult.Completion);
        await Assert.That(kernelResult.Snapshot).IsEqualTo(docResult.Snapshot);
        await Assert.That(kernelResult.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(kernelResult.TerminalOutcome).IsEqualTo(docResult.TerminalOutcome);
        await Assert.That(kernelResult.Revision).IsEqualTo(3L);
        await Assert.That(kernelResult.Revision).IsEqualTo(docResult.Revision);
        await Assert.That(kernelResult.DispatchedNodes.SequenceEqual(["primary", "secondary"])).IsTrue();
        await Assert.That(kernelResult.DispatchedNodes.SequenceEqual(docResult.DispatchedNodes)).IsTrue();
        await Assert.That(kernelResult.PrimaryAttempts).IsEqualTo(transientFailures + 1);
        await Assert.That(kernelResult.PrimaryAttempts).IsEqualTo(docResult.PrimaryAttempts);
        await Assert.That(kernelResult.MemoSubstepExecutions).IsEqualTo(1);
        await Assert.That(docResult.MemoSubstepExecutions).IsEqualTo(1);
        await Assert.That(kernelResult.LivePrimaryAttemptHistoryCount).IsEqualTo(transientFailures + 1);
        await Assert.That(docResult.SettledPrimaryAttemptHistoryCountV1).IsEqualTo(transientFailures + 1);
        await Assert.That(docResult.SettledPrimaryAttemptHistoryCountV2).IsEqualTo(transientFailures + 2);
        await Assert.That(kernelResult.SettledSecondaryAttemptHistoryCountV1).IsEqualTo(1);
        await Assert.That(kernelResult.SettledSecondaryAttemptHistoryCountV2).IsEqualTo(2);
        await Assert.That(kernelResult.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelResult.AllocatorIntentCount).IsEqualTo(0L);
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task KernelRetryExhaustionSettlesTerminallyOrRoutesThroughOnFailureContinuationWithParity(
        bool imperative,
        bool recoverOnFailure)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        var docResult = await RunExhaustionOrFinalFailureArmAsync(
            imperative,
            recoverOnFailure,
            finalFailureMessage: null,
            deadline,
            useWorkflowKernel: false,
            ct);
        var kernelResult = await RunExhaustionOrFinalFailureArmAsync(
            imperative,
            recoverOnFailure,
            finalFailureMessage: null,
            deadline,
            useWorkflowKernel: true,
            ct);

        await Assert.That(kernelResult.Completion).IsEqualTo(docResult.Completion);
        await Assert.That(kernelResult.Snapshot).IsEqualTo(docResult.Snapshot);
        await Assert.That(kernelResult.TerminalOutcome).IsEqualTo(docResult.TerminalOutcome);
        await Assert.That(kernelResult.Revision).IsEqualTo(docResult.Revision);
        await Assert.That(kernelResult.DispatchedNodes.SequenceEqual(docResult.DispatchedNodes)).IsTrue();
        await Assert.That(kernelResult.PrimaryAttempts).IsEqualTo(3);
        await Assert.That(docResult.PrimaryAttempts).IsEqualTo(3);
        await Assert.That(kernelResult.AttemptHistoryCountV1).IsEqualTo(3);
        await Assert.That(docResult.AttemptHistoryCountV1).IsEqualTo(3);
        await Assert.That(kernelResult.PrimaryJobState).IsEqualTo(JobStateV1.Failed);
        await Assert.That(docResult.PrimaryJobState).IsEqualTo(JobStateV1.Failed);
        await Assert.That(kernelResult.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelResult.AllocatorIntentCount).IsEqualTo(0L);

        if (recoverOnFailure)
        {
            await Assert.That(kernelResult.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(kernelResult.Revision).IsEqualTo(3L);
            await Assert.That(kernelResult.DispatchedNodes.SequenceEqual(["primary", "fallback"])).IsTrue();
            await Assert.That(kernelResult.FallbackAttempts).IsEqualTo(2);
            await Assert.That(docResult.FallbackAttempts).IsEqualTo(2);
            await Assert.That(kernelResult.Snapshot.State.Status).IsEqualTo("recovered");
            await Assert.That(kernelResult.Snapshot.State.Value).IsEqualTo(81);
        }
        else
        {
            await Assert.That(kernelResult.TerminalOutcome).IsEqualTo(EdgeKind.Failure);
            await Assert.That(kernelResult.Revision).IsEqualTo(2L);
            await Assert.That(kernelResult.DispatchedNodes.SequenceEqual(["primary"])).IsTrue();
            await Assert.That(kernelResult.FallbackAttempts).IsEqualTo(0);
            await Assert.That(kernelResult.Snapshot.State.Status).IsEqualTo("primary-failed");
        }
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task KernelRetryNonRetryableJobExceptionAbortsOnAttemptOneAndPassesBoundedReasonToOnFailure(
        bool imperative,
        bool recoverOnFailure)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        string oversizedReason = "fatal-validation:" + new string('x', 300);
        string expectedBounded = SupervisorStore.BoundFinalReason(oversizedReason);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        var docResult = await RunExhaustionOrFinalFailureArmAsync(
            imperative,
            recoverOnFailure,
            finalFailureMessage: oversizedReason,
            deadline,
            useWorkflowKernel: false,
            ct);
        var kernelResult = await RunExhaustionOrFinalFailureArmAsync(
            imperative,
            recoverOnFailure,
            finalFailureMessage: oversizedReason,
            deadline,
            useWorkflowKernel: true,
            ct);

        await Assert.That(kernelResult.PrimaryAttempts).IsEqualTo(1);
        await Assert.That(docResult.PrimaryAttempts).IsEqualTo(1);
        await Assert.That(kernelResult.AttemptHistoryCountV1).IsEqualTo(1);
        await Assert.That(docResult.AttemptHistoryCountV1).IsEqualTo(1);
        await Assert.That(kernelResult.Snapshot.State.FailureReason).IsEqualTo(expectedBounded);
        await Assert.That(kernelResult.Snapshot.State.FailureReason!.Length).IsEqualTo(256);
        await Assert.That(kernelResult.Completion).IsEqualTo(docResult.Completion);
        await Assert.That(kernelResult.Snapshot).IsEqualTo(docResult.Snapshot);
        await Assert.That(kernelResult.TerminalOutcome).IsEqualTo(docResult.TerminalOutcome);
        await Assert.That(kernelResult.Revision).IsEqualTo(docResult.Revision);
        await Assert.That(kernelResult.DispatchedNodes.SequenceEqual(docResult.DispatchedNodes)).IsTrue();
        await Assert.That(kernelResult.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelResult.AllocatorIntentCount).IsEqualTo(0L);
    }

    [Test]
    [Arguments(false, true)]
    [Arguments(false, false)]
    [Arguments(true, true)]
    [Arguments(true, false)]
    public async Task KernelRetryEffectPlanReconciliationQuarantinesNullOrDeclaredEffectsToReviewRequired(
        bool imperative,
        bool nullEffectPlan)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        IWorkerEffectPlan plan = nullEffectPlan
            ? new KernelRetryNullEffectPlan()
            : new KernelRetryDeclaredEffectPlan();
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);

        var docReview = await RunEffectPlanQuarantineArmAsync(imperative, plan, deadline, useWorkflowKernel: false, ct);
        var kernelReview = await RunEffectPlanQuarantineArmAsync(imperative, plan, deadline, useWorkflowKernel: true, ct);

        await Assert.That(kernelReview.Invocations).IsEqualTo(1);
        await Assert.That(docReview.Invocations).IsEqualTo(1);
        await Assert.That(kernelReview.Snapshot.Completion).IsNull();
        await Assert.That(docReview.Snapshot.Completion).IsNull();
        await Assert.That(kernelReview.Snapshot).IsEqualTo(docReview.Snapshot);
        await Assert.That(kernelReview.Snapshot.State.Status).IsEqualTo("prepared");
        await Assert.That(kernelReview.Snapshot.State.Value).IsEqualTo(11);
        await Assert.That(kernelReview.JobState).IsEqualTo(JobStateV1.ReviewRequired);
        await Assert.That(docReview.JobState).IsEqualTo(JobStateV1.ReviewRequired);
        await Assert.That(kernelReview.HistoryTailKind).IsEqualTo("WorkflowReviewRequired");
        await Assert.That(kernelReview.MartenDocumentCount).IsEqualTo(0);
        await Assert.That(kernelReview.AllocatorIntentCount).IsEqualTo(0L);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task KernelRetryCallerTransactionStartFallbackRetriesOnSharedDirectPoolWithDormantSupervisor(bool imperative)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string fallbackPrefix = "f" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-test";
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var service = KernelRetryCatalog.CompiledService;
        var handle = SelectHandle(imperative);
        var attemptCounts = new ConcurrentDictionary<(string Scope, int Input), int>();
        var effectIds = new ConcurrentDictionary<(string Scope, int Input), Guid>();
        Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> retryHandler = (_, input, ctx, _) =>
        {
            string keyScope = ctx.EffectId.ToString("N");
            int attempt = attemptCounts.AddOrUpdate((keyScope, input), 1, static (_, c) => c + 1);
            Guid recorded = effectIds.GetOrAdd((keyScope, input), ctx.EffectId);
            if (recorded != ctx.EffectId)
            {
                throw new InvalidOperationException("EffectId drifted across retry.");
            }

            int requiredAttempts = input < 50 ? 3 : 2;
            if (attempt < requiredAttempts)
            {
                throw new InvalidOperationException($"transient-{attempt}");
            }

            return ValueTask.FromResult(input + 40);
        };

        try
        {
            await using var source = new NpgsqlDataSourceBuilder(connectionString).ApplyBifrostDefaults().Build();
            using var host = BuildKernelRetryHost(
                source,
                prefix,
                tenant,
                useWorkflowKernel: true,
                effectPlan: new FixtureRerunEffectPlan(),
                handler: retryHandler);

            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);

            var initial = new KernelRetryOrder(10, DateTimeOffset.UtcNow.AddMinutes(5));

            WorkflowStartResult<KernelRetryOrder>.Accepted kernelAccepted;
            await using (var scope = host.Services.CreateAsyncScope())
            {
                var runClient = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                kernelAccepted = (WorkflowStartResult<KernelRetryOrder>.Accepted)await runClient.StartAsync(
                    handle,
                    initial,
                    "kernel-direct-" + Guid.NewGuid().ToString("N"),
                    ct);
            }

            WorkflowRunIdentity kernelTxIdentity;
            await using (var txScope = host.Services.CreateAsyncScope())
            await using (var conn = await source.OpenConnectionAsync(ct))
            {
                await using var tx = await conn.BeginTransactionAsync(ct);
                var rawClient = txScope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
                var (startRes, postCommit) = await rawClient.StartWorkflowAsync(
                    handle,
                    initial,
                    "kernel-caller-tx-" + Guid.NewGuid().ToString("N"),
                    tx,
                    ct);
                var accepted = (WorkflowStartResult.Accepted)startRes;
                kernelTxIdentity = new WorkflowRunIdentity(
                    accepted.Receipt.Tenant,
                    accepted.Receipt.Scope,
                    accepted.Receipt.Generation,
                    new VersionedKey(accepted.Receipt.Workflow, accepted.Receipt.Version),
                    accepted.Receipt.GraphDigest)
                {
                    ActivationId = accepted.Receipt.ActivationId,
                };
                await tx.CommitAsync(ct);
                await postCommit.AfterCommitAsync();
            }

            var kernelCompletion = await kernelAccepted.Run.WaitForCompletionAsync(ct);
            var kernelSucceeded = kernelCompletion as WorkflowCompletion<KernelRetryOrder>.Succeeded;
            await Assert.That(kernelSucceeded).IsNotNull();

            WorkflowRunDocument? settledKernelTxSnap = null;
            while (settledKernelTxSnap?.TerminalOutcome is null)
            {
                ct.ThrowIfCancellationRequested();
                var kernelRow = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
                    source,
                    tenant,
                    kernelTxIdentity.Workflow.Name,
                    kernelTxIdentity.Workflow.Version,
                    kernelTxIdentity.Scope,
                    ct);
                if (kernelRow is not null)
                {
                    settledKernelTxSnap = EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow);
                }

                if (settledKernelTxSnap?.TerminalOutcome is null)
                {
                    await Task.Delay(15, ct);
                }
            }

            var settledKernelTxState = settledKernelTxSnap.State.Deserialize<KernelRetryOrder>(JsonSerializerOptions.Web)!;
            await Assert.That(settledKernelTxSnap.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settledKernelTxSnap.Revision).IsEqualTo(3);
            await Assert.That(settledKernelTxState).IsEqualTo(kernelSucceeded!.State);

            var store = host.Services.GetRequiredService<IDocumentStore>();
            await using (var verifyQuery = store.QuerySession())
            {
                int supervisorLaunches = await SqlSupervisorAndBatchStore.CountAllLaunchesAsync(store, ct);
                await Assert.That(supervisorLaunches).IsEqualTo(0);
                int kernelDocCount = await verifyQuery.Query<WorkflowRunDocument>()
                    .Where(d => d.Run.Scope == kernelAccepted.Receipt.Scope || d.Run.Scope == kernelTxIdentity.Scope)
                    .CountAsync(ct);
                await Assert.That(kernelDocCount).IsEqualTo(0);
            }

            await host.StopAsync(ct);

            using var fallbackHost = BuildKernelRetryHost(
                source,
                fallbackPrefix,
                tenant,
                useWorkflowKernel: false,
                effectPlan: new FixtureRerunEffectPlan(),
                handler: retryHandler);

            await fallbackHost.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await fallbackHost.StartAsync(ct);

            WorkflowRunIdentity txRunIdentity;
            await using (var txScope = fallbackHost.Services.CreateAsyncScope())
            await using (var conn = await source.OpenConnectionAsync(ct))
            {
                await using var tx = await conn.BeginTransactionAsync(ct);
                var rawClient = txScope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
                var (startRes, postCommit) = await rawClient.StartWorkflowAsync(
                    handle,
                    initial,
                    "caller-tx-" + Guid.NewGuid().ToString("N"),
                    tx,
                    ct);
                var accepted = (WorkflowStartResult.Accepted)startRes;
                txRunIdentity = new WorkflowRunIdentity(
                    accepted.Receipt.Tenant,
                    accepted.Receipt.Scope,
                    accepted.Receipt.Generation,
                    new VersionedKey(accepted.Receipt.Workflow, accepted.Receipt.Version),
                    accepted.Receipt.GraphDigest)
                {
                    ActivationId = accepted.Receipt.ActivationId,
                };
                await tx.CommitAsync(ct);
                await postCommit.AfterCommitAsync();
            }

            var fallbackStore = fallbackHost.Services.GetRequiredService<IDocumentStore>();
            WorkflowRunDocument? settledTxDoc = null;
            var docKey = WorkflowRunDocument.Key(txRunIdentity);
            while (settledTxDoc?.TerminalOutcome is null)
            {
                ct.ThrowIfCancellationRequested();
                await using var query = fallbackStore.QuerySession();
                settledTxDoc = await query.LoadAsync<WorkflowRunDocument>(docKey, ct);
                if (settledTxDoc?.TerminalOutcome is null)
                {
                    await Task.Delay(15, ct);
                }
            }

            var txFinalState = settledTxDoc.State.Deserialize<KernelRetryOrder>(JsonSerializerOptions.Web)!;
            await Assert.That(settledTxDoc.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settledTxDoc.Revision).IsEqualTo(3);
            await Assert.That(txFinalState).IsEqualTo(kernelSucceeded.State);

            int fallbackLaunches = await SqlSupervisorAndBatchStore.CountAllLaunchesAsync(fallbackStore, ct);
            await Assert.That(fallbackLaunches).IsEqualTo(0)
                .Because("caller-transaction fallback retries run in-place on DirectStepExecutionService while SupervisorPollingService remains dormant");

            await using (var checkConn = await source.OpenConnectionAsync(ct))
            {
                await using var txKernelCmd = new NpgsqlCommand(
                    "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2",
                    checkConn);
                txKernelCmd.Parameters.AddWithValue(tenant);
                txKernelCmd.Parameters.AddWithValue(txRunIdentity.Scope);
                await Assert.That((long)(await txKernelCmd.ExecuteScalarAsync(ct))!).IsEqualTo(0L);
            }

            await fallbackHost.StopAsync(ct);
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
            await DropCarrierSchemasAsync(fallbackPrefix);
        }
    }

    /// <summary>
    /// Exercises mid-attempt lease expiry across two hosts: reclaiming an expired attempt-1 lease resumes at attempt 2
    /// with a stable <c>EffectId</c>, whereas reclaiming an expired final attempt (<c>MaxAttempts</c>) settles without
    /// executing an <c>MaxAttempts + 1</c> attempt and routes through <c>OnFailure</c>.
    /// </summary>
    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task KernelRetryMidAttemptLeaseExpiryRecoversOnAttemptOneAndEnforcesCeilingOnMaxAttempts(
        bool imperative,
        bool useWorkflowKernel)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(90)));
        var ct = timeout.Token;
        var handle = SelectHandle(imperative);
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "tenant-test";

        string prefix1 = "p" + Guid.NewGuid().ToString("N");
        try
        {
            var host1Entered = new TaskCompletionSource<Guid>(TaskCreationOptions.RunContinuationsAsynchronously);
            var host2Effects = new ConcurrentQueue<(int Input, Guid EffectId)>();
            WorkflowRunId runId1;

            await using (var source1 = new NpgsqlDataSourceBuilder(connectionString).ApplyBifrostDefaults().Build())
            {
                using (var host1 = BuildKernelRetryHost(
                    source1,
                    prefix1,
                    tenant,
                    useWorkflowKernel,
                    new FixtureRerunEffectPlan(),
                    async (_, input, ctx, token) =>
                    {
                        if (input == 11)
                        {
                            host1Entered.TrySetResult(ctx.EffectId);
                            await Task.Delay(Timeout.InfiniteTimeSpan, token);
                        }

                        return input + 10;
                    }))
                {
                    await host1.Services.MigrateBifrostWorkflowStorageAsync(ct);
                    await host1.StartAsync(ct);
                    await using var scope = host1.Services.CreateAsyncScope();
                    var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                    var started = (WorkflowStartResult<KernelRetryOrder>.Accepted)await client.StartAsync(
                        handle,
                        new KernelRetryOrder(10, DateTimeOffset.UtcNow.AddMinutes(5)),
                        "crash-a1-" + Guid.NewGuid().ToString("N"),
                        ct);
                    runId1 = started.Run.Id;
                    _ = await host1Entered.Task.WaitAsync(ct);
                    await host1.StopAsync(ct);
                }

                Guid attempt1Effect = await host1Entered.Task;
                using (var host2 = BuildKernelRetryHost(
                    source1,
                    prefix1,
                    tenant,
                    useWorkflowKernel,
                    new FixtureRerunEffectPlan(),
                    (_, input, ctx, _) =>
                    {
                        host2Effects.Enqueue((input, ctx.EffectId));
                        return ValueTask.FromResult(input + 10);
                    }))
                {
                    await host2.StartAsync(ct);
                    await using var scope = host2.Services.CreateAsyncScope();
                    var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                    var reopened = (await client.GetRunAsync(handle, runId1, ct))!;
                    var completion = await reopened.WaitForCompletionAsync(ct);
                    var succeeded = completion as WorkflowCompletion<KernelRetryOrder>.Succeeded;
                    await Assert.That(succeeded).IsNotNull();
                    await Assert.That(succeeded!.State.Status).IsEqualTo("completed");
                    await Assert.That(succeeded.State.Value).IsEqualTo(33);
                    await host2.StopAsync(ct);
                }

                var primaryOnHost2 = host2Effects.Where(e => e.Input == 11).ToArray();
                await Assert.That(primaryOnHost2.Length).IsEqualTo(1);
                await Assert.That(primaryOnHost2[0].EffectId).IsEqualTo(attempt1Effect);
            }
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix1);
        }

        string prefix2 = "p" + Guid.NewGuid().ToString("N");
        try
        {
            int primaryInvocations = 0;
            int fallbackInvocations = 0;
            var enteredFinalAttempt = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            WorkflowRunId runId2;

            await using (var source2 = new NpgsqlDataSourceBuilder(connectionString).ApplyBifrostDefaults().Build())
            {
                using (var host1 = BuildKernelRetryHost(
                    source2,
                    prefix2,
                    tenant,
                    useWorkflowKernel,
                    new FixtureRerunEffectPlan(),
                    async (_, input, _, token) =>
                    {
                        if (input == 21)
                        {
                            int n = Interlocked.Increment(ref primaryInvocations);
                            if (n < 3)
                            {
                                throw new InvalidOperationException($"attempt-{n}-transient");
                            }

                            enteredFinalAttempt.TrySetResult(true);
                            await Task.Delay(Timeout.InfiniteTimeSpan, token);
                        }

                        Interlocked.Increment(ref fallbackInvocations);
                        return input + 10;
                    }))
                {
                    await host1.Services.MigrateBifrostWorkflowStorageAsync(ct);
                    await host1.StartAsync(ct);
                    await using var scope = host1.Services.CreateAsyncScope();
                    var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                    var started = (WorkflowStartResult<KernelRetryOrder>.Accepted)await client.StartAsync(
                        handle,
                        new KernelRetryOrder(20, DateTimeOffset.UtcNow.AddMinutes(5), RecoverOnFailure: true),
                        "crash-a3-" + Guid.NewGuid().ToString("N"),
                        ct);
                    runId2 = started.Run.Id;
                    await enteredFinalAttempt.Task.WaitAsync(ct);
                    await host1.StopAsync(ct);
                }

                using (var host2 = BuildKernelRetryHost(
                    source2,
                    prefix2,
                    tenant,
                    useWorkflowKernel,
                    new FixtureRerunEffectPlan(),
                    (_, input, _, _) =>
                    {
                        if (input == 21)
                        {
                            Interlocked.Increment(ref primaryInvocations);
                        }
                        else
                        {
                            Interlocked.Increment(ref fallbackInvocations);
                        }

                        return ValueTask.FromResult(input + 10);
                    }))
                {
                    await host2.StartAsync(ct);
                    await using var scope = host2.Services.CreateAsyncScope();
                    var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                    var reopened = (await client.GetRunAsync(handle, runId2, ct))!;
                    var completion = await reopened.WaitForCompletionAsync(ct);
                    var succeeded = completion as WorkflowCompletion<KernelRetryOrder>.Succeeded;
                    await Assert.That(succeeded).IsNotNull();
                    await Assert.That(succeeded!.State.Status).IsEqualTo("recovered");
                    await Assert.That(succeeded.State.Value).IsEqualTo(81);
                    await Assert.That(succeeded.State.FailureReason)
                        .IsEqualTo("Isolated worker stopped before producing a successful result.");
                    await host2.StopAsync(ct);
                }

                await Assert.That(Volatile.Read(ref primaryInvocations)).IsEqualTo(3)
                    .Because("reclaiming an expired lease after final attempt MaxAttempts settles without executing an MaxAttempts + 1 attempt");
                await Assert.That(Volatile.Read(ref fallbackInvocations)).IsEqualTo(1);
            }
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix2);
        }
    }

    private static WorkflowHandle<KernelRetryOrder> SelectHandle(bool imperative) =>
        imperative
            ? KernelRetryCatalog.Workflows.ImperativeRetryV1
            : KernelRetryCatalog.Workflows.FluentRetryV1;

    private static IHost BuildKernelRetryHost(
        NpgsqlDataSource source,
        string prefix,
        string tenant,
        bool useWorkflowKernel,
        IWorkerEffectPlan? effectPlan,
        Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>> handler)
    {
        var service = KernelRetryCatalog.CompiledService;
        var serializers = JsonSerializerOptions.Web;
        var schemas = new DurableWorkflowSchemas
        {
            Documents = prefix + "doc",
            Messages = prefix + "msg",
            Queues = prefix + "queue",
        };
        var deployment = new WorkflowDeployment
        {
            Bindings = new KernelRetryCatalogContinuationBindings(serializers).Activate(service.Coordinator, Digest(Schema)),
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
                new() { Pool = 8, PerTenant = 8 })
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
                if (effectPlan is not null)
                {
                    options.Services.AddSingleton(effectPlan);
                    options.Services.AddBifrostJournalWorkerEffectReconciliation();
                    options.Services.AddBifrostEffectReview<FixtureEffectReviewAccess>();
                    options.Services.AddBifrostWorkflowEffects(
                        [new(tenant, EffectDestination, TimeSpan.FromMinutes(10), new FixtureEffectVerifier())]);
                }

                options.Services.AddBifrost(service, serializers)
                    .UsePostgres(options, source, schemas)
                    .AddAllRoles<RunGrants>(
                        deployment,
                        routes,
                        NewSupervisorLimits(),
                        new() { Interval = TimeSpan.FromMilliseconds(20), MaxOwned = 8, ScanBatch = 16 },
                        configure: workflowOptions => workflowOptions.UseWorkflowKernel = useWorkflowKernel)
                    .Bind(KernelRetryCatalog.Jobs.ExecuteV1, handler);
            })
            .Build();
    }

    private static async Task<TransientRetryArmObservation> RunTransientRetryParityArmAsync(
        bool imperative,
        int transientFailures,
        DateTimeOffset deadline,
        bool useWorkflowKernel,
        CancellationToken ct)
    {
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-test";
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var handle = SelectHandle(imperative);
        int primaryAttempts = 0;
        int memoSubstepExecutions = 0;
        int liveKernelPrimaryAttempts = 0;
        var seenPrimaryEffects = new ConcurrentQueue<Guid>();
        var seenPrimaryWorkIds = new ConcurrentQueue<Guid>();
        var seenPrimaryAttemptIds = new ConcurrentQueue<Guid>();
        var executedStepNodes = new ConcurrentQueue<string>();
        var seenStepEffects = new ConcurrentDictionary<Guid, byte>();
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "producer" };
        var jobKey = new JobKeyV1("kernel-retry-proof", "execute", 1);

        try
        {
            await using var source = new NpgsqlDataSourceBuilder(connectionString).ApplyBifrostDefaults().Build();
            IHost? builtHost = null;
            using var host = BuildKernelRetryHost(
                source,
                prefix,
                tenant,
                useWorkflowKernel,
                new FixtureRerunEffectPlan(),
                async (_, input, ctx, token) =>
                {
                    if (seenStepEffects.TryAdd(ctx.EffectId, 1))
                    {
                        executedStepNodes.Enqueue(input == 100 ? "primary" : "secondary");
                    }

                    if (input == 100)
                    {
                        seenPrimaryEffects.Enqueue(ctx.EffectId);
                        seenPrimaryWorkIds.Enqueue(ctx.WorkId);
                        seenPrimaryAttemptIds.Enqueue(ctx.AttemptId);
                        int memoized = await ctx.RunAsync(
                            "primary-memo",
                            FixtureFairnessJson.Default.Int32,
                            _ =>
                            {
                                Interlocked.Increment(ref memoSubstepExecutions);
                                return ValueTask.FromResult(input + 10);
                            },
                            schemaId: Schema,
                            cancellationToken: token);

                        int current = Interlocked.Increment(ref primaryAttempts);
                        if (current <= transientFailures)
                        {
                            throw new InvalidOperationException($"transient-primary-{current}");
                        }

                        if (useWorkflowKernel && builtHost is not null)
                        {
                            await using var probeScope = builtHost.Services.CreateAsyncScope();
                            var probeHistory = probeScope.ServiceProvider.GetRequiredService<IRemoteJobAttemptHistory>();
                            var livePage = (await probeHistory.FindAttemptHistoryAsync(principal, jobKey, ctx.WorkId, 0, 20, token))!;
                            liveKernelPrimaryAttempts = livePage.Entries.Count();
                        }

                        return memoized;
                    }

                    return input + 20;
                });
            builtHost = host;

            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();

            var started = (WorkflowStartResult<KernelRetryOrder>.Accepted)await client.StartAsync(
                handle,
                new KernelRetryOrder(99, deadline),
                "transient-arm-" + Guid.NewGuid().ToString("N"),
                ct);
            var completion = await started.Run.WaitForCompletionAsync(ct);
            var snapshot = await started.Run.GetSnapshotAsync(ct);

            Guid[] effects = [.. seenPrimaryEffects];
            Guid[] workIds = [.. seenPrimaryWorkIds];
            Guid[] attemptIds = [.. seenPrimaryAttemptIds];
            await Assert.That(effects.Distinct().Count()).IsEqualTo(1);
            await Assert.That(workIds.Distinct().Count()).IsEqualTo(1);
            await Assert.That(attemptIds.Distinct().Count()).IsEqualTo(transientFailures + 1);

            if (useWorkflowKernel)
            {
                var history = await started.Run.ReadHistoryAsync(cancellationToken: ct).ToListAsync(ct);
                await Assert.That(history.Select(u => (u.Cursor.Sequence, u.Kind, u.Node)).SequenceEqual([
                    (1L, "StepDispatched", "primary"),
                    (2L, "StepDispatched", "secondary"),
                    (3L, "WorkflowSucceeded", handle.Workflow),
                ])).IsTrue();
            }

            int docPrimaryV1 = 0;
            int docPrimaryV2 = 0;
            int kernelSecondaryV1 = 0;
            int kernelSecondaryV2 = 0;
            if (useWorkflowKernel)
            {
                Guid settledWorkId = await ResolveSettledKernelWorkIdAsync(source, tenant, started.Receipt, ct);
                var attemptHistoryV1 = scope.ServiceProvider.GetRequiredService<IRemoteJobAttemptHistory>();
                var attemptHistoryV2 = scope.ServiceProvider.GetRequiredService<IRemoteJobAttemptHistoryV2>();
                var v1Page = (await attemptHistoryV1.FindAttemptHistoryAsync(principal, jobKey, settledWorkId, 0, 20, ct))!;
                var v2Page = (await attemptHistoryV2.FindAttemptHistoryV2Async(principal, jobKey, settledWorkId, 0, 20, ct))!;
                kernelSecondaryV1 = v1Page.Entries.Count();
                kernelSecondaryV2 = v2Page.Entries.Count();
            }
            else
            {
                (docPrimaryV1, docPrimaryV2) = await ReadAllocatorAttemptJournalCountsAsync(source, tenant, workIds[0], ct);
            }

            var (terminalOutcome, revision, checkpointNodes, martenDocs, intentRows) =
                await InspectRunStorageAsync(host, source, prefix, tenant, started.Receipt, useWorkflowKernel, ct);
            string[] dispatchedNodes = useWorkflowKernel ? checkpointNodes : [.. executedStepNodes];

            await host.StopAsync(ct);

            return new TransientRetryArmObservation(
                completion,
                snapshot,
                terminalOutcome,
                revision,
                dispatchedNodes,
                primaryAttempts,
                memoSubstepExecutions,
                liveKernelPrimaryAttempts,
                docPrimaryV1,
                docPrimaryV2,
                kernelSecondaryV1,
                kernelSecondaryV2,
                martenDocs,
                intentRows);
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
        }
    }

    private static async Task<ExhaustionArmObservation> RunExhaustionOrFinalFailureArmAsync(
        bool imperative,
        bool recoverOnFailure,
        string? finalFailureMessage,
        DateTimeOffset deadline,
        bool useWorkflowKernel,
        CancellationToken ct)
    {
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-test";
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var handle = SelectHandle(imperative);
        int primaryAttempts = 0;
        int fallbackAttempts = 0;
        var fallbackEffects = new ConcurrentQueue<Guid>();
        var executedStepNodes = new ConcurrentQueue<string>();
        var seenStepEffects = new ConcurrentDictionary<Guid, byte>();
        Guid primaryEffect = Guid.Empty;
        Guid primaryWorkId = Guid.Empty;

        try
        {
            await using var source = new NpgsqlDataSourceBuilder(connectionString).ApplyBifrostDefaults().Build();
            using var host = BuildKernelRetryHost(
                source,
                prefix,
                tenant,
                useWorkflowKernel,
                new FixtureRerunEffectPlan(),
                (_, input, ctx, _) =>
                {
                    if (seenStepEffects.TryAdd(ctx.EffectId, 1))
                    {
                        executedStepNodes.Enqueue(input == 21 ? "primary" : "fallback");
                    }

                    if (input == 21)
                    {
                        primaryEffect = ctx.EffectId;
                        primaryWorkId = ctx.WorkId;
                        Interlocked.Increment(ref primaryAttempts);
                        if (finalFailureMessage is not null)
                        {
                            throw new NonRetryableJobException(finalFailureMessage);
                        }

                        throw new InvalidOperationException("exhausted-primary");
                    }

                    fallbackEffects.Enqueue(ctx.EffectId);
                    int fb = Interlocked.Increment(ref fallbackAttempts);
                    if (finalFailureMessage is null && fb == 1)
                    {
                        throw new InvalidOperationException("transient-fallback-once");
                    }

                    return ValueTask.FromResult(input + 10);
                });

            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var started = (WorkflowStartResult<KernelRetryOrder>.Accepted)await client.StartAsync(
                handle,
                new KernelRetryOrder(20, deadline, RecoverOnFailure: recoverOnFailure),
                "exhaust-arm-" + Guid.NewGuid().ToString("N"),
                ct);
            var completion = await started.Run.WaitForCompletionAsync(ct);
            var snapshot = await started.Run.GetSnapshotAsync(ct);

            if (recoverOnFailure)
            {
                Guid[] fbEffects = [.. fallbackEffects];
                await Assert.That(fbEffects.Distinct().Count()).IsEqualTo(1);
                await Assert.That(fbEffects[0]).IsNotEqualTo(primaryEffect);
            }

            var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "producer" };
            var jobKey = new JobKeyV1("kernel-retry-proof", "execute", 1);
            Guid firstInvocationId = started.Receipt.FirstInvocation!.Value;

            JobStateV1 primaryState;
            int attemptHistoryCountV1;
            if (useWorkflowKernel)
            {
                var activations = host.Services.GetRequiredService<WorkflowActivationCatalog>();
                var resolvedWork = (await EmbeddedWorkflowKernelStore.TryResolveKernelWorkByInvocationIdAsync(
                    source,
                    prefix + "doc",
                    tenant,
                    firstInvocationId,
                    ct))!;
                var primaryIntent = DurableCoordinator.ReconstructKernelIntentStatic(activations, resolvedWork)!;
                using var primaryPayloadDoc = JsonDocument.Parse(primaryIntent.InputBytes.ToArray());
                var primaryRequest = new JobRequestV1(
                    1,
                    jobKey,
                    tenant,
                    primaryIntent.InvocationId.ToString("N"),
                    primaryIntent.OperationKey,
                    primaryIntent.Run.Generation,
                    primaryIntent.InputSchema,
                    primaryPayloadDoc.RootElement.Clone(),
                    primaryIntent.AdmissionDeadline);
                var statusByRequest = scope.ServiceProvider.GetRequiredService<IRemoteJobStatus>();
                primaryState = (await statusByRequest.FindStatusAsync(principal, primaryRequest, ct))!.State;

                Guid settledWorkId = await ResolveSettledKernelWorkIdAsync(source, tenant, started.Receipt, ct);
                var attemptHistory = scope.ServiceProvider.GetRequiredService<IRemoteJobAttemptHistory>();
                var attemptHistoryV2 = scope.ServiceProvider.GetRequiredService<IRemoteJobAttemptHistoryV2>();
                var v1 = (await attemptHistory.FindAttemptHistoryAsync(principal, jobKey, settledWorkId, 0, 20, ct))!;
                var v2 = (await attemptHistoryV2.FindAttemptHistoryV2Async(principal, jobKey, settledWorkId, 0, 20, ct))!;
                if (!recoverOnFailure)
                {
                    attemptHistoryCountV1 = v1.Entries.Count();
                    await Assert.That(v2.Entries.Count()).IsEqualTo(attemptHistoryCountV1 + 1);
                }
                else
                {
                    int expectedFallbackAttempts = finalFailureMessage is null ? 2 : 1;
                    await Assert.That(v1.Entries.Count()).IsEqualTo(expectedFallbackAttempts);
                    await Assert.That(v2.Entries.Count()).IsEqualTo(expectedFallbackAttempts + 1);
                    var persistedPrimaryAttempts = await EmbeddedWorkflowKernelStore.ReadKernelAttemptTimestampsAsync(
                        source,
                        tenant,
                        primaryWorkId,
                        ct);
                    if (finalFailureMessage is not null)
                    {
                        await Assert.That(persistedPrimaryAttempts.Count).IsEqualTo(0);
                    }

                    attemptHistoryCountV1 = Math.Max(1, persistedPrimaryAttempts.Count);
                }
            }
            else
            {
                (int v1Count, int v2Count) = await ReadAllocatorAttemptJournalCountsAsync(source, tenant, primaryWorkId, ct);
                attemptHistoryCountV1 = v1Count;
                await Assert.That(v2Count).IsEqualTo(v1Count + 1);
                primaryState = await ReadAllocatorIntentJobStateAsync(source, tenant, primaryWorkId, ct);
            }

            var (terminalOutcome, revision, checkpointNodes, martenDocs, intentRows) =
                await InspectRunStorageAsync(host, source, prefix, tenant, started.Receipt, useWorkflowKernel, ct);
            string[] dispatchedNodes = useWorkflowKernel ? checkpointNodes : [.. executedStepNodes];

            await host.StopAsync(ct);

            return new ExhaustionArmObservation(
                completion,
                snapshot,
                terminalOutcome,
                revision,
                dispatchedNodes,
                primaryAttempts,
                fallbackAttempts,
                attemptHistoryCountV1,
                primaryState,
                martenDocs,
                intentRows);
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
        }
    }

    private static async Task<ReviewArmObservation> RunEffectPlanQuarantineArmAsync(
        bool imperative,
        IWorkerEffectPlan effectPlan,
        DateTimeOffset deadline,
        bool useWorkflowKernel,
        CancellationToken ct)
    {
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-test";
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var handle = SelectHandle(imperative);
        int invocations = 0;
        Guid capturedWorkId = Guid.Empty;

        try
        {
            await using var source = new NpgsqlDataSourceBuilder(connectionString).ApplyBifrostDefaults().Build();
            using var host = BuildKernelRetryHost(
                source,
                prefix,
                tenant,
                useWorkflowKernel,
                effectPlan,
                (_, _, ctx, _) =>
                {
                    capturedWorkId = ctx.WorkId;
                    Interlocked.Increment(ref invocations);
                    throw new InvalidOperationException("ambiguous-side-effect");
                });

            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);

            await using var scope = host.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var started = (WorkflowStartResult<KernelRetryOrder>.Accepted)await client.StartAsync(
                handle,
                new KernelRetryOrder(10, deadline),
                "review-arm-" + Guid.NewGuid().ToString("N"),
                ct);

            var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "producer" };
            var jobKey = new JobKeyV1("kernel-retry-proof", "execute", 1);
            var statusByWorkId = scope.ServiceProvider.GetRequiredService<IRemoteJobStatusByWorkId>();

            JobStatusV1? status = null;
            while (status?.State != JobStateV1.ReviewRequired)
            {
                ct.ThrowIfCancellationRequested();
                if (Volatile.Read(ref invocations) >= 1)
                {
                    Guid lookupWorkId = useWorkflowKernel
                        ? await TryResolveKernelWorkIdOrEmptyAsync(source, tenant, started.Receipt, ct)
                        : capturedWorkId;
                    if (lookupWorkId != Guid.Empty)
                    {
                        status = await statusByWorkId.FindStatusByWorkIdAsync(principal, jobKey, lookupWorkId, ct);
                    }
                }

                if (status?.State != JobStateV1.ReviewRequired)
                {
                    await Task.Delay(15, ct);
                }
            }

            var snapshot = await started.Run.GetSnapshotAsync(ct);
            string historyTailKind = string.Empty;
            if (useWorkflowKernel)
            {
                var history = await started.Run.ReadHistoryAsync(cancellationToken: ct).ToListAsync(ct);
                historyTailKind = history[^1].Kind;
            }

            var (_, _, _, martenDocs, intentRows) =
                await InspectRunStorageAsync(host, source, prefix, tenant, started.Receipt, useWorkflowKernel, ct);

            await host.StopAsync(ct);

            return new ReviewArmObservation(
                invocations,
                snapshot,
                status.State,
                historyTailKind,
                martenDocs,
                intentRows);
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
        }
    }

    private static async Task<(int V1Count, int V2Count)> ReadAllocatorAttemptJournalCountsAsync(
        NpgsqlDataSource source,
        string tenant,
        Guid workId,
        CancellationToken ct)
    {
        await using var conn = await source.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT count(*) FILTER (WHERE kind <> 3)::integer,
                   count(*)::integer
            FROM bifrost_allocation.read_attempt_journal($1, $2)
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workId);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        return (reader.GetInt32(0), reader.GetInt32(1));
    }

    private static async Task<JobStateV1> ReadAllocatorIntentJobStateAsync(
        NpgsqlDataSource source,
        string tenant,
        Guid workId,
        CancellationToken ct)
    {
        await using var conn = await source.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(
            "SELECT outcome_kind FROM bifrost_allocation.intent WHERE tenant = $1 AND work_id = $2",
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workId);
        short raw = Convert.ToInt16(await cmd.ExecuteScalarAsync(ct));
        return (AllocationOutcomeKind)raw switch
        {
            AllocationOutcomeKind.Succeeded => JobStateV1.Succeeded,
            AllocationOutcomeKind.Failed => JobStateV1.Failed,
            AllocationOutcomeKind.Cancelled => JobStateV1.Cancelled,
            AllocationOutcomeKind.ReviewRequired => JobStateV1.ReviewRequired,
            AllocationOutcomeKind.Superseded => JobStateV1.Superseded,
            _ => JobStateV1.Unclassified,
        };
    }

    private static async Task<Guid> ResolveSettledKernelWorkIdAsync(
        NpgsqlDataSource source,
        string tenant,
        WorkflowStartReceipt receipt,
        CancellationToken ct)
    {
        Guid workId = await TryResolveKernelWorkIdOrEmptyAsync(source, tenant, receipt, ct);
        await Assert.That(workId).IsNotEqualTo(Guid.Empty);
        return workId;
    }

    private static async Task<Guid> TryResolveKernelWorkIdOrEmptyAsync(
        NpgsqlDataSource source,
        string tenant,
        WorkflowStartReceipt receipt,
        CancellationToken ct)
    {
        await using var conn = await source.OpenConnectionAsync(ct);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT active_work_id
            FROM bifrost_server.workflow_run
            WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(receipt.Workflow);
        cmd.Parameters.AddWithValue(receipt.Version);
        cmd.Parameters.AddWithValue(receipt.Scope);
        return await cmd.ExecuteScalarAsync(ct) is Guid g ? g : Guid.Empty;
    }

    private static async Task<(EdgeKind? TerminalOutcome, long Revision, string[] DispatchedNodes, int MartenDocs, long IntentRows)> InspectRunStorageAsync(
        IHost host,
        NpgsqlDataSource source,
        string prefix,
        string tenant,
        WorkflowStartReceipt receipt,
        bool useWorkflowKernel,
        CancellationToken ct)
    {
        var store = host.Services.GetRequiredService<IDocumentStore>();
        int martenDocs = 0;
        await using (var query = store.QuerySession())
        {
            martenDocs += await query.Query<WorkflowRunDocument>().CountAsync(ct);
            martenDocs += await query.Query<WorkflowVisitDocument>().CountAsync(ct);
            martenDocs += await query.Query<WorkflowResultDocument>().CountAsync(ct);
            martenDocs += await query.Query<WorkflowRunSeedDocument>().CountAsync(ct);
        }

        await using var conn = await source.OpenConnectionAsync(ct);
        await using var intentCmd = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1",
            conn);
        intentCmd.Parameters.AddWithValue(prefix);
        long intentRows = (long)(await intentCmd.ExecuteScalarAsync(ct))!;

        if (useWorkflowKernel)
        {
            var kernelRow = (await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
                source,
                tenant,
                receipt.Workflow,
                receipt.Version,
                receipt.Scope,
                ct))!;
            var snap = EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow);
            await using var cpCmd = new NpgsqlCommand(
                """
                SELECT node_key
                FROM bifrost_server.workflow_checkpoint
                WHERE run_id = $1 AND node_key IS NOT NULL
                ORDER BY revision ASC
                """,
                conn);
            cpCmd.Parameters.AddWithValue(kernelRow.RunId);
            var nodes = new List<string>();
            await using (var reader = await cpCmd.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    nodes.Add(reader.GetString(0));
                }
            }

            return (snap.TerminalOutcome, snap.Revision, [.. nodes], martenDocs, intentRows);
        }
        else
        {
            var runIdentity = new WorkflowRunIdentity(
                tenant,
                receipt.Scope,
                receipt.Generation,
                new VersionedKey(receipt.Workflow, receipt.Version),
                receipt.GraphDigest)
            {
                ActivationId = receipt.ActivationId,
            };
            await using var query = store.QuerySession();
            var doc = (await query.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(runIdentity), ct))!;
            var visits = await query.Query<WorkflowVisitDocument>()
                .Where(v => v.Visit.Intent.Run.Scope == receipt.Scope)
                .ToListAsync(ct);
            string[] orderedVisitNodes = [.. visits
                .OrderBy(v => v.Id)
                .Select(v => v.Visit.Intent.Node)];
            return (doc.TerminalOutcome, doc.Revision, orderedVisitNodes, martenDocs, intentRows);
        }
    }

    private sealed class KernelRetryNullEffectPlan : IWorkerEffectPlan
    {
        public IReadOnlyCollection<WorkflowEffectIntent>? Describe(IsolatedWorkerRequest request) => null;
    }

    private sealed class KernelRetryDeclaredEffectPlan : IWorkerEffectPlan
    {
        public IReadOnlyCollection<WorkflowEffectIntent>? Describe(IsolatedWorkerRequest request) =>
            [new WorkflowEffectIntent(new(request.Address.InvocationId, "charge"), EffectDestination, Digest("charge"), TimeSpan.FromMinutes(1))];
    }

    private sealed record TransientRetryArmObservation(
        WorkflowCompletion<KernelRetryOrder> Completion,
        WorkflowSnapshot<KernelRetryOrder> Snapshot,
        EdgeKind? TerminalOutcome,
        long Revision,
        string[] DispatchedNodes,
        int PrimaryAttempts,
        int MemoSubstepExecutions,
        int LivePrimaryAttemptHistoryCount,
        int SettledPrimaryAttemptHistoryCountV1,
        int SettledPrimaryAttemptHistoryCountV2,
        int SettledSecondaryAttemptHistoryCountV1,
        int SettledSecondaryAttemptHistoryCountV2,
        int MartenDocumentCount,
        long AllocatorIntentCount);

    private sealed record ExhaustionArmObservation(
        WorkflowCompletion<KernelRetryOrder> Completion,
        WorkflowSnapshot<KernelRetryOrder> Snapshot,
        EdgeKind? TerminalOutcome,
        long Revision,
        string[] DispatchedNodes,
        int PrimaryAttempts,
        int FallbackAttempts,
        int AttemptHistoryCountV1,
        JobStateV1 PrimaryJobState,
        int MartenDocumentCount,
        long AllocatorIntentCount);

    private sealed record ReviewArmObservation(
        int Invocations,
        WorkflowSnapshot<KernelRetryOrder> Snapshot,
        JobStateV1 JobState,
        string HistoryTailKind,
        int MartenDocumentCount,
        long AllocatorIntentCount);

    private static readonly JsonSerializerOptions BenchPrettyJson = new() { WriteIndented = true };

    [Test]
    [NotInParallel]
    [KernelRetryBenchmarkRequested]
    public async Task KernelRetryPairedAbbaBenchmark()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
        var ct = timeout.Token;
        string outputPath = Environment.GetEnvironmentVariable("BIFROST_KERNEL_RETRY_BENCH_JSON")!;
        string adminConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;

        const int runsPerCell = 512;
        const int warmupRuns = 32;
        const int producers = 16;
        const int slots = 128;
        int[] failureRatesPercent = [0, 5, 25];
        bool[] abbaArms = [false, true, true, false];

        var cells = new List<KernelRetryBenchCellResult>(failureRatesPercent.Length * abbaArms.Length);
        foreach (int failPct in failureRatesPercent)
        {
            for (int cellIdx = 0; cellIdx < abbaArms.Length; cellIdx++)
            {
                bool useKernel = abbaArms[cellIdx];
                var cellResult = await RunSingleRetryBenchCellAsync(
                    adminConn,
                    failPct,
                    cellIdx,
                    useKernel,
                    warmupRuns,
                    runsPerCell,
                    producers,
                    slots,
                    ct);
                cells.Add(cellResult);
            }
        }

        Directory.CreateDirectory(Path.GetDirectoryName(outputPath)!);
        string json = JsonSerializer.Serialize(cells, BenchPrettyJson);
        await File.WriteAllTextAsync(outputPath, json, ct);
    }

    private static async Task<KernelRetryBenchCellResult> RunSingleRetryBenchCellAsync(
        string adminConn,
        int failureRatePercent,
        int cellIndex,
        bool useWorkflowKernel,
        int warmupRuns,
        int measuredRuns,
        int producerCount,
        int slotCount,
        CancellationToken ct)
    {
        string dbName = $"bench575_{failureRatePercent}_{cellIndex}_{Guid.NewGuid().ToString("N")[..8]}";
        await ExecuteAsync(adminConn, $"CREATE DATABASE \"{dbName}\"");
        string cellConn = new NpgsqlConnectionStringBuilder(adminConn)
        {
            Database = dbName,
            MaxPoolSize = 160,
        }.ConnectionString;

        try
        {
            await ExecuteAsync(cellConn, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements;");
            string prefix = "b" + Guid.NewGuid().ToString("N")[..12];
            string tenant = "tenant-test";
            var service = KernelRetryCatalog.CompiledService;
            var serializers = JsonSerializerOptions.Web;
            var handle = new WorkflowHandle<KernelRetryOrder>(
                "kernel-retry-proof",
                "fluent-retry",
                1,
                "kernel.retry.order.v1");
            var schemas = new DurableWorkflowSchemas
            {
                Documents = prefix + "doc",
                Messages = prefix + "msg",
                Queues = prefix + "queue",
            };
            var deployment = new WorkflowDeployment
            {
                Bindings = new KernelRetryCatalogContinuationBindings(serializers).Activate(service.Coordinator, Digest(Schema)),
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
                    new() { Pool = slotCount, PerTenant = slotCount })
                {
                    Pending = new() { Pool = 2048, PerTenant = 2048 },
                })]);

            var failedOnceEffects = new ConcurrentDictionary<Guid, byte>();
            long dispatchCounter = 0;

            await using var source = new NpgsqlDataSourceBuilder(cellConn).ApplyBifrostDefaults().Build();
            using var host = Host.CreateDefaultBuilder()
                .ConfigureLogging(logging => logging.ClearProviders())
                .UseWolverine(options =>
                {
                    options.Services.AddSingleton<IDurableWorkflowStartPolicy, KernelTestAllowAllStartPolicy>();
                    options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
                    options.Services.AddSingleton<IDurableResultReader>(new FixtureBindings(service.Coordinator));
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
                            new() { Interval = TimeSpan.FromMilliseconds(20), MaxOwned = slotCount, ScanBatch = slotCount },
                            configure: workflowOptions => workflowOptions.UseWorkflowKernel = useWorkflowKernel)
                        .Bind(KernelRetryCatalog.Jobs.ExecuteV1, (_, input, ctx, _) =>
                        {
                            if (failureRatePercent > 0 && failedOnceEffects.TryAdd(ctx.EffectId, 1))
                            {
                                long ordinal = Interlocked.Increment(ref dispatchCounter) - 1;
                                bool shouldFail = failureRatePercent switch
                                {
                                    5 => ordinal % 20 == 0,
                                    25 => ordinal % 4 == 0,
                                    _ => (ordinal % 100) < failureRatePercent,
                                };
                                if (shouldFail)
                                {
                                    throw new InvalidOperationException("bench-transient-first-attempt");
                                }
                            }

                            return ValueTask.FromResult(input + 10);
                        });
                })
                .Build();

            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);

            var deadline = DateTimeOffset.UtcNow.AddMinutes(15);
            int completedSecondarySteps = 0;

            await DriveClosedLoopBatchAsync(host, source, prefix, schemas.Documents, useWorkflowKernel, handle, warmupRuns, warmupRuns, producerCount, slotCount, deadline, "warmup", () => Volatile.Read(ref completedSecondarySteps), ct);

            Interlocked.Exchange(ref dispatchCounter, 0);
            failedOnceEffects.Clear();

            await using var observerConn = await source.OpenConnectionAsync(ct);
            uint dbOid;
            await using (var oidCmd = new NpgsqlCommand("SELECT oid FROM pg_database WHERE datname = current_database()", observerConn))
            {
                dbOid = Convert.ToUInt32(await oidCmd.ExecuteScalarAsync(ct));
            }

            await using (var resetCmd = new NpgsqlCommand("SELECT pg_stat_statements_reset(0, $1::oid, 0)", observerConn))
            {
                resetCmd.Parameters.AddWithValue((long)dbOid);
                await resetCmd.ExecuteNonQueryAsync(ct);
            }

            string beforeWal;
            await using (var walBeforeCmd = new NpgsqlCommand("SELECT pg_current_wal_insert_lsn()::text", observerConn))
            {
                beforeWal = (string)(await walBeforeCmd.ExecuteScalarAsync(ct))!;
            }

            long startTimestamp = System.Diagnostics.Stopwatch.GetTimestamp();
            await DriveClosedLoopBatchAsync(host, source, prefix, schemas.Documents, useWorkflowKernel, handle, measuredRuns, warmupRuns + measuredRuns, producerCount, slotCount, deadline, "measure", () => Volatile.Read(ref completedSecondarySteps), ct);
            double elapsedSeconds = System.Diagnostics.Stopwatch.GetElapsedTime(startTimestamp).TotalSeconds;

            long walBytes;
            await using (var walAfterCmd = new NpgsqlCommand("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::bigint", observerConn))
            {
                walAfterCmd.Parameters.AddWithValue(beforeWal);
                walBytes = (long)(await walAfterCmd.ExecuteScalarAsync(ct))!;
            }

            long topLevelStatements;
            await using (var stmtCmd = new NpgsqlCommand(
                """
                SELECT COALESCE(SUM(calls), 0)::bigint
                FROM pg_stat_statements
                WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                  AND toplevel IS TRUE
                  AND query NOT ILIKE '%pg_stat_statements%'
                  AND query NOT ILIKE '%pg_current_wal_insert_lsn%'
                  AND query NOT ILIKE '%pg_wal_lsn_diff%'
                  AND query NOT ILIKE '%bench_settled_probe%'
                """,
                observerConn))
            {
                topLevelStatements = (long)(await stmtCmd.ExecuteScalarAsync(ct))!;
            }

            int martenRunDocs = 0;
            int martenVisitDocs = 0;
            var docStore = host.Services.GetRequiredService<IDocumentStore>();
            await using (var query = docStore.QuerySession())
            {
                martenRunDocs = await query.Query<WorkflowRunDocument>().CountAsync(ct);
                martenVisitDocs = await query.Query<WorkflowVisitDocument>().CountAsync(ct);
            }

            long kernelRunRows = 0;
            long kernelCheckpointRows = 0;
            long allocatorIntentRows;
            if (useWorkflowKernel)
            {
                await using var countCmd = new NpgsqlCommand(
                    """
                    SELECT (SELECT count(*) FROM bifrost_server.workflow_run WHERE service_schema = $1),
                           (SELECT count(*) FROM bifrost_server.workflow_checkpoint AS cp JOIN bifrost_server.workflow_run AS wr ON wr.run_id = cp.run_id WHERE wr.service_schema = $1),
                           (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $2)
                    """,
                    observerConn);
                countCmd.Parameters.AddWithValue(schemas.Documents);
                countCmd.Parameters.AddWithValue(prefix);
                await using var r = await countCmd.ExecuteReaderAsync(ct);
                await r.ReadAsync(ct);
                kernelRunRows = r.GetInt64(0);
                kernelCheckpointRows = r.GetInt64(1);
                allocatorIntentRows = r.GetInt64(2);
            }
            else
            {
                await using var countCmd = new NpgsqlCommand(
                    "SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1",
                    observerConn);
                countCmd.Parameters.AddWithValue(prefix);
                allocatorIntentRows = (long)(await countCmd.ExecuteScalarAsync(ct))!;
            }

            await host.StopAsync(ct);
            NpgsqlConnection.ClearPool(observerConn);

            int totalRunsInDb = warmupRuns + measuredRuns;
            return new KernelRetryBenchCellResult(
                failureRatePercent,
                cellIndex,
                useWorkflowKernel,
                measuredRuns,
                elapsedSeconds,
                measuredRuns / elapsedSeconds,
                topLevelStatements,
                (double)topLevelStatements / measuredRuns,
                walBytes,
                (double)walBytes / measuredRuns,
                useWorkflowKernel ? 0 : martenRunDocs - warmupRuns,
                useWorkflowKernel ? 0 : Math.Max(0, martenVisitDocs),
                useWorkflowKernel ? kernelRunRows - warmupRuns : 0,
                useWorkflowKernel ? kernelCheckpointRows - (warmupRuns * 3) : 0,
                useWorkflowKernel ? allocatorIntentRows : allocatorIntentRows - warmupRuns,
                totalRunsInDb);
        }
        finally
        {
            await ExecuteAsync(
                adminConn,
                $"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{dbName}' AND pid <> pg_backend_pid();");
            await ExecuteAsync(adminConn, $"DROP DATABASE IF EXISTS \"{dbName}\"");
        }
    }

    private static async Task DriveClosedLoopBatchAsync(
        IHost host,
        NpgsqlDataSource source,
        string pool,
        string docSchema,
        bool useWorkflowKernel,
        WorkflowHandle<KernelRetryOrder> handle,
        int runCount,
        int expectedTotalSettled,
        int producerCount,
        int slotCount,
        DateTimeOffset deadline,
        string tag,
        Func<int> readSecondaryDone,
        CancellationToken ct)
    {
        _ = readSecondaryDone;
        int nextIndex = 0;
        using var inFlight = new SemaphoreSlim(slotCount, slotCount);
        var tasks = new Task[producerCount];
        for (int p = 0; p < producerCount; p++)
        {
            tasks[p] = Task.Run(
                async () =>
                {
                    await using var scope = host.Services.CreateAsyncScope();
                    var client = scope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
                    while (true)
                    {
                        int idx = Interlocked.Increment(ref nextIndex) - 1;
                        if (idx >= runCount)
                        {
                            break;
                        }

                        await inFlight.WaitAsync(ct);
                        try
                        {
                            var res = await client.StartWorkflowAsync(
                                handle,
                                new KernelRetryOrder(50, deadline),
                                $"{tag}-{idx}",
                                ct);
                            if (res is not WorkflowStartResult.Accepted)
                            {
                                throw new InvalidOperationException($"Unexpected start result: {res}");
                            }
                        }
                        finally
                        {
                            inFlight.Release();
                        }
                    }
                },
                ct);
        }

        await Task.WhenAll(tasks);

        await using var probeConn = await source.OpenConnectionAsync(ct);
        string probeSql = useWorkflowKernel
            ? """
              /* bench_settled_probe */
              SELECT (COALESCE((SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1), 0)
                    + (SELECT count(*)::integer FROM bifrost_server.workflow_queue WHERE pool = $1)) = 0
                 AND (SELECT count(*)::integer FROM bifrost_server.workflow_run WHERE service_schema = $2 AND status = 'Succeeded') = $3
              """
            : $"""
               /* bench_settled_probe */
               SELECT (COALESCE((SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1), 0)
                     + (SELECT count(*)::integer FROM bifrost_allocation.open_work WHERE pool = $1)) = 0
                  AND (SELECT count(*)::integer FROM {docSchema}.mt_doc_workflowrundocument) = $2
               """;
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            await using var cmd = new NpgsqlCommand(probeSql, probeConn);
            cmd.Parameters.AddWithValue(pool);
            if (useWorkflowKernel)
            {
                cmd.Parameters.AddWithValue(docSchema);
            }

            cmd.Parameters.AddWithValue(expectedTotalSettled);
            if (await cmd.ExecuteScalarAsync(ct) is true)
            {
                break;
            }

            await Task.Delay(5, ct);
        }
    }

    internal sealed record KernelRetryBenchCellResult(
        int FailureRatePercent,
        int CellIndex,
        bool UseWorkflowKernel,
        int MeasuredRuns,
        double ElapsedSeconds,
        double RunsPerSecond,
        long TopLevelStatements,
        double StatementsPerRun,
        long WalBytes,
        double WalBytesPerRun,
        int MeasuredMartenRunDocs,
        int TotalMartenVisitDocs,
        long MeasuredKernelRunRows,
        long MeasuredKernelCheckpointRows,
        long MeasuredAllocatorIntentRows,
        int TotalDbRuns);

    internal sealed class KernelRetryBenchmarkRequestedAttribute()
        : SkipAttribute("Set BIFROST_KERNEL_RETRY_BENCH_JSON to run the paired PostgreSQL 16 ABBA kernel retry benchmark.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("BIFROST_KERNEL_RETRY_BENCH_JSON")));
    }
}
